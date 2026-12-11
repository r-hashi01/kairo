# kairo の追加検証

復旧時の競合を再現し、通常のテストより長い負荷や障害を試すための補助です。時間値を CI の合否に使わず、正しさとして固定できた競合は通常テストに置きます（ADR 0056）。

## 組み込み SDK の復旧

```sh
go test -race -tags qualification ./sdk/go -run '^TestSDKRecoveryQualification' -v
```

Go SDK の復旧で競合する順序を、テストの時計と保存先の待ち合わせで作ります。実時間の上限は、応答がないときにテストを打ち切るために使います。検査を一つに絞るには、`-run` にテスト名を指定します。

同じ検査を公開版と修正候補の両方に当てるには、リポジトリ内の参照を指定します。各コミットを一時ディレクトリに展開して測るので、手元の作業ツリーを切り替える手間はありません。以前の版で再現した場合も、後続の候補を続けて検査します。確認したいテストだけを選ぶときは `KAIRO_RECOVERY_TEST` に `-run` の正規表現を渡します。

```sh
scripts/qualification/compare-sdk-recovery.sh v0.6.0 HEAD
```

| 観測する契約 | 以前の検証ですり抜けた経路 |
|---|---|
| 非保護の試行はバックオフ前に再送されない | ADR 0085 の試験は、意図を書かずに待っていた実のステップを再送できることを確かめていた。非保護も意図を書かないため、同じ判定に入った（#192） |
| 古い結果を受けても、新しい試行のリースが残る | コアが古い結果を無視しても、保存先は活性化番号だけを使ってリースを消せた。結果とリースの両方を観測する |
| 再起動後の作用設定から、以前の試行が未実行だったと推定しない | 同じ設定での再起動では、現在のプランと失った試行のプランが違うケースを通らなかった |
| 届いていない子の復旧は、待ちモードで根の再生を起こす | 子を直接起こさない試験だけでは、直接の親がそれ自身も子である構成を検査できない。親の完了が先なら、誤って始めた再試行はバックオフ中に取り消される（#193） |
| `Close` 後に、保存先の読み出しを待っていた再駆動が始まらない | 読み出しを止めてから `Close` し、再開してもワークフロー関数が呼ばれないことを観測する |

### 古い復旧と現在のリース（TLC の反例から Go の性質テストへ）

`古い結果を受けても、新しい試行のリースが残る` は、TLC のモデルと Go の性質テストで確かめます。

```sh
scripts/qualification/tlc-stale-recovery.sh   # モデルを検査し、反例を sdk/go/testdata/recovery/ に書く（tlc-trace.sh を使う）
KAIRO_RECOVERY_TEST='^TestSDKRecoveryQualificationLeaseFollowsCore$' \
  scripts/qualification/compare-sdk-recovery.sh v0.6.0 45694c3
```

モデル（`tla/StaleRecovery.tla`）の前提は次のとおりです。

- 対象は、実行 1 件・非保護のステップ 1 つ・プロセス 2 つ（`p1`、`p2`）・試行は最大 2 回です。
- リースは、ステップごとに 1 行です。止まったプロセスのリースは期限が切れ、生きているプロセスが同じ試行を最大 2 回見つけます（#192 の、根のリプレイと子自身の回復の 2 経路）。見つけた試行の結果不明は、後から適用します。
- コアは、外に出ている試行以外の結果を無視します。

`LeaseByAttempt = TRUE`（修正後の規則：適用された結果か、試行が外に出ていないときだけリースを消す）では、`StaleRecoveryKeepsCurrentLease`（外に出ている試行には、その試行のリースがある）が、37 の状態すべてで成り立ちます。`StaleRecoveryAnyOutcome.cfg`（どの結果でもリースを消す、v0.6.0 の規則）では、7 手の反例が出ます。p1 が試行 1 を始めて止まり、p2 が同じ試行を 2 回見つけ、1 回目の回復の後に試行 2 が始まり、遅れた 2 回目の回復が試行 2 のリースを消す、という並びです。

反例の各手は、モデルの変数 `op` から取り出し、`stale-recovery-tlc.json` に保存します。`recovery_property_test.go` は、同じ保存先と時計を持つ 2 つの runtime（owner `p1`・`p2`）に、各手を次のように当てます。各 runtime は、テスト用のハンドラーで手順を実行します。

| モデル | Go |
|---|---|
| `start p` | p の `run`。試行 1 が p のハンドラーに届くまで待つ |
| `crash p` | p の runtime を閉じる（ハンドラーは取り消され、その結果は適用されない）。時計をリースの長さより進める |
| `observe q` | 保存先の `Recoverable` から、止まったプロセスのリースを取っておく |
| `recover q a` | 取っておいた試行 a のリースで、q の `unknownOutcome` |
| `fire p` | 期限の来た再試行の timer を、p の `fire` で発火。次の試行が p のハンドラーに届くまで待つ |
| `complete p a` | p のハンドラーが試行 a で成功を返し、p の runtime がその結果を適用する |

時計を進めるときは、各 runtime の最後の掃除の時刻も進めます。復旧はモデルの手としてだけ起こり、runtime 自身の掃除では起こりません。リースの長さは 10 分にして、テストの間にリースの更新（期限の書き換え）が起きないようにしています。

各手の後に、次の 3 つを確かめます。

- 試行が外に出ていれば、その試行のリースがあり、その Act と試行番号がコアの状態（開始時にコアが送り出した活性化）と一致する。
- リースがあれば、その試行が外に出ている。
- 手の前にあった同じステップ・同じ試行のリース行が、所有者と期限も含めて変わっていない。

一致しなければ、その手と行の差を出して止めます。反例の最後まで通ったら、試行 2 がハンドラーに届いて外に出ていることを確かめます。そのハンドラーが成功を返し、runtime がそれを適用して実行が `completed` になるところまで確かめます。

同じ手の列からランダムに作った 300 列（12 手まで、`KAIRO_RECOVERY_RUNS` で変更）にも、同じ確認を当てます。どの手も進められなくなったときも、seed と手の列を出して止めます。

比較スクリプトは、比較先から展開した反例（`*-tlc.json`）を消してから、作業ツリーのテストと反例を同じパスへ写します。走るのは作業ツリーの反例だけです。次の 2 つで確かめました。

- 作業ツリーの反例を目印の手に替え、同名の反例を持つ f493210 と比べた。直す前は、比較先にもともとある反例を読んでいた。
- 比較先にだけ `removed-tlc.json` を置いた。直す前は、その反例も走っていた。

| 版 | 結果 |
|---|---|
| v0.6.0 | 反例の 7 手目（`recover p2 1`）で失敗：`attempt 2 is out in the core, but the store's leases are []`。ランダムも seed 39 で同じ失敗 |
| 45694c3（#195） | 反例の再生、試行 2 のハンドラーでの完了、ランダム 300 列がすべて通る |

この性質テストは、以前の例示テスト `TestSDKRecoveryQualificationStaleAttemptKeepsNewLease` を置き換えました。置き換え後も同じ故障を検出することを、次のように確かめています。

- 置き換え前のテストも、v0.6.0 では `stale outcome changed the new attempt's lease` で失敗し、45694c3 では通る。
- 45694c3 に、古い結果が現在のリースの期限を書き換える故障を一時的に入れると、両方とも失敗する。性質テストは 7 手目で `the lease of attempt 2 changed`（行の差つき）を出し、ランダムも seed と手の列を出して止まる。
- 45694c3 に、古い結果が現在のリースを別の Act へ移す故障を一時的に入れると、両方とも失敗する。性質テストは 7 手目で、外に出ている試行のステップと違う Act のリースを出す。
- 45694c3 に、runtime がハンドラーへ手順を渡さない故障を一時的に入れると、性質テストは 1 手目で `attempt 1 never reached p1's handler` で失敗する。

### 届いていない子のアクション（TLC の軌跡を 3 つの SDK へ）

ADR 0062 の待ちモードの契約を、TLC のモデルと Go・TypeScript・Python の runtime で確かめます。契約は「復旧で子を見つけても、その子に根からのリプレイが届くまでは、子のアクションを呼び出さない」です（#193）。

```sh
scripts/qualification/tlc-unreached-child.sh   # モデルを検査し、軌跡を traces/ に書く
KAIRO_RECOVERY_SDKS="go ts python" \
KAIRO_RECOVERY_TEST='^TestSDKRecoveryQualificationUnreachedChildContract$' \
  scripts/qualification/compare-sdk-recovery.sh 45694c3 5771c59
```

Python には wasmtime が要ります。TLC の検査と軌跡の書き出しは、両方のモデルで共通の `tlc-trace.sh` が行います。

モデル（`tla/UnreachedChild.tla`）の前提は次のとおりです。

- 木は、根 → 直接の親 → 対象の子と、その子のアクション held です。
- 最初のプロセスが held の最中に止まり、同じ owner の次のプロセスが引き継ぎます。引き継ぐのは、根の失った駆動（そのリプレイは根のガードで待つ）と、held の失ったリースです。
- 根と直接の親は、それぞれのガードが「続ける」と答えたときだけ、次の workflow へ進みます。ガードの答えは 4 通りすべてを探索します。続けない workflow は終わり、その下を取り消します。

`UnreachedChild.cfg`（修正後の規則：届いていない子の復旧は、根の駆動を起こす）では、`ActionOnlyFromRoot`（held が呼ばれるのは、根からのリプレイが直接の親と対象の子に届いた後だけ）と `AtMostOnce` が、16 の状態すべてで成り立ちます。

`UnreachedChildWakeParent.cfg`（旧規則：held の直接の親である対象の子を、単独で駆動する。ガードは #193 の形）では、4 手の反例が出ます。

- `unreached-child-tlc.json`：`init true false, sweep, drive child, elapse, call`

正の確認には、修正後のモデルで held が呼ばれる軌跡を TLC に出させます（`UnreachedChildReached.cfg` の `NoCall`）。

- `reached-child-tlc.json`：`init true true, sweep, answer root, answer parent, elapse, call`

軌跡は言語共通の JSON です。3 つの SDK は、それを同じ順で当てます。

- Go：`sdk/go/recovery_unreached_test.go`
- TypeScript：`sdk/ts/qualification/unreached-child.test.ts`
- Python：`sdk/python/qualification/test_unreached_child.py`

どれも通常のテストには入っていません。各 SDK は、最初のプロセスで held の最中に閉じ、ガードの答えを止められるようにしたうえで、手を次のように当てます。

| モデル | 3 つの SDK |
|---|---|
| `init r p` | 次のプロセスの、根と直接の親のガードの答えを決める |
| `sweep` | 同じ owner で開いて始める（失ったものを引き継ぐ）。根のガードが問われるまで待つ |
| `elapse` | held のバックオフ（1ms）が過ぎるだけの時間（300ms）、held の呼び出しを待つ |
| `answer w` | w のガードに答えさせる。続けるなら次のガードが問われるまで、続けないなら根が終わるまで待つ |
| `drive child`、`call` | runtime 自身の動き。当てない（モデルが、実装のすることとして示す手） |

各手の後に、ハンドラーが実際に呼ばれた回数で契約を確かめます。held が呼ばれていれば、根と直接の親のガードがどちらも「続ける」と答えた後でなければなりません。また、呼ばれるのは 1 回までです。

最後に、残ったガードに答えて、根の結果を確かめます。

- 根からのリプレイが子に届いた場合：held が 1 回だけ呼ばれ、根が `"ok"` で完了する。
- 届かなかった場合：held は 0 回で、根は失敗し、木の実行はすべて終わっている。

固定シードの操作列（8 列、`KAIRO_UNREACHED_SEEDS` で変更）は、ガードの答えと、`elapse` と `answer` の順をシードで決めます。失敗したときは、SDK、シード（または軌跡）、操作列、契約を最初に破った手を出します。

| 版 | Go | TypeScript | Python |
|---|---|---|---|
| 45694c3（#192 だけ修正） | 失敗 | 失敗 | 失敗 |
| 5771c59（#192 と #193 を修正、#195 と #196 を合わせたもの） | 通る | 通る | 通る |

45694c3 での失敗の中身は、次のとおりです。

- 3 つの SDK とも、反例・正の軌跡・シードのすべてで、根からのリプレイが子に届く前に held が呼ばれます。
- 反例で最初に破る手は、`sweep` か `elapse` です。held は数 ms で呼ばれるので、`sweep` の待ちの間に呼ばれることがあります。
- 正の軌跡では `answer root` で破ります（直接の親のガードが答える前）。

5771c59 では、反例で held が 0 回で根が失敗し、正の軌跡で held が 1 回呼ばれて根が完了します。

実行時間（Apple M4 Max、比較スクリプトでの各 SDK のビルドと実行の合計）は次のとおりです。

| | Go（`-race`） | TypeScript | Python |
|---|---|---|---|
| 5771c59（全部通る） | 8 秒（テストは 4.9 秒、うちシード 3.1 秒） | 17 秒（シード 6.2 秒、wasm のビルドを含む） | 8 秒（テストは 7.7 秒） |
| 45694c3（最初の失敗で止まる） | 4 秒 | 11 秒 | 1 秒 |

通る版の時間は、ほとんどが `elapse` の待ち（300ms）です。held が呼ばれないことを確かめるためにこの待ちが要るので、シードの数に比例して伸びます。

これは v0.6.0 から修正候補まで同じ条件を当てるための検証です。通常の CI で守る契約は、修正 PR の回帰テストに置きます。プロセスが実際に消えた場合は [`verify-kairo`](../../.claude/skills/verify-kairo/SKILL.md) の SIGKILL 手順を使います。同じ owner を開き直す試験で、前のプロセスの終了を境にするなら、その終了を確認してから開きます（#194）。

WASM の呼び出しを追加・変更する差分は、同梱の組に加え、同じ ABI 番号の直前の配布物を TS・Python の `wasm` 指定で読み込んで確かめます。起動時に呼ばれない export は、変更した操作まで実行します。#195 では新しい SDK と旧 WASM で、Python は読み込み時、TS は復旧時に export の不足が表に出ました。

## 複数 process の qualification

GitHub Issue #12 の最初の実測と、そこから見つかった競合は [`docs/qualification-2026-11-09.ja.md`](../../docs/qualification-2026-11-09.ja.md) にあります。

```sh
scripts/qualify-kairod.sh
KAIRO_QUALIFY_PROCESSES=4 KAIRO_QUALIFY_RUNS=1000 \
  KAIRO_QUALIFY_INFLIGHT=25 KAIRO_QUALIFY_TIMEOUT_SECONDS=1800 \
  KAIRO_QUALIFY_SETTLE_SECONDS=30 \
  KAIRO_QUALIFY_OUT=/tmp/kairo-soak \
  scripts/qualify-kairod.sh
```

1 台の file tier（fsync あり）の kairod へ、Go・Python・TypeScript の driver を同数つなぎます。各 workflow は non-idempotent な real action、timer、signal wait を通ります。real action は run ごとのファイルを `O_EXCL` 相当で作るので、二度実行されると driver が失敗します。

`KAIRO_QUALIFY_RUNS` は process ごとの総数、`KAIRO_QUALIFY_INFLIGHT` は process ごとの同時 workflow 数です。`tick` は workflow ごとの処理ではなく process 全体の ready workflow を drain する操作なので、SDK自身が各 process 内で直列化します。harnessは複数の呼び出し元からその性質も試します。長時間化には、同時数を際限なく増やさず `RUNS` を増やします。

`KAIRO_QUALIFY_TIMEOUT_SECONDS` は各 driver process 全体の上限です。上限で worker が止まると、実行中だった non-idempotent action は意図どおり結果不明の `blocked` になり得るため、soak の予定時間より十分長くします。

各 driver は自分の workload が終わってもすぐには worker を閉じず、全driverが完了barrierへ着くまで待ちます。同じactionを複数processが配るため、これは別processの実行中actionを終了時に切断しないためです。

出力には、言語・process ごとのログ、kairod の RSS の時系列、workflow 数、real action marker 数、負荷終了直後と静置後の RSS を残します。`kairod-stats.jsonl` は1秒ごとの `/v1/stats` を持ち、`Starts` から shard・tier ごとのwindow、開始確認中、待ち、拒否累計、start queue・inbox・WAL/group-commitの移動平均を追えます。`kairod-obs.jsonl` はrunとstep dispatchの時刻を持ちます。各driver logの `phase=worker` はworkerでのstep受取時刻とhandler実行時間を持つため、dispatchとの対応を調べられます。`phase=claim_drive` はprocess全体のTick（claim requestに続くworkflow replayを含む）の所要時間で、純粋なclaim時間の上限として扱います。これらの時間値はraw measurementであり、合否条件ではありません。RSS は保持中の終了 marker、Go の heap と OS の都合を含む観測値であり、1 回の増減だけでは leak と判定しません。同じ件数の roundを増やし、仕事が止まった後も増え続けるかを確認します。

この harness が最初に見つけた、node / plan の同時登録が固定名の一時ファイルを奪い合う競合は、`api.TestWriteJSONConcurrentAtomicReplace` に短い回帰テストとして移しました。

## process-level の障害注入

```sh
KAIRO_FAULT_OUT=/tmp/kairo-fault scripts/fault-kairod.sh
```

現在の scenario は、real action の結果が耐久化し、子の timer で suspend した後に kairod を `SIGKILL` します。timer の期限を daemon 停止中に越え、同じデータディレクトリで kairod と別の SDK instance を起動します。workflow が signal wait と完了まで進み、real action marker が 1 個だけであることを確認します。

worker disconnect で non-idempotent real action が blocked になり、unprotected だけが別 worker へ渡る性質は `protocol.TestWorkerDisconnect` が決定的に検証しています。意図の耐久化 ack を遅らせる性質は `engine.TestRealCommandWaitsForDurableIntent` が検証します。process-level scenario は、これらを置き換えず、実 binary・file WAL・再起動をまたぐ接続部分を補います。

## 同じ条件での性能比較

比較元を別ディレクトリに用意し、現在の checkout と交互に測ります。

```sh
KAIRO_BENCH_REPETITIONS=5 \
  scripts/bench-compare.sh /tmp/kairo-baseline /tmp/kairo-bench-results
```

各回の `scripts/bench.sh` の生出力（machine、Go version、load を含む）と、transition、5-node CPU、throughput、handoff p99、待機 memory の中央値・最小・最大を保存します。比較中は電源モード、Go version、データの置き場を変えず、他の重い仕事を止めます。load が高い結果は保存しても合否の根拠にはしません。

## まだ別判断であるもの

- async URL action over kairod: ADR 0070（提案）
- wait より先に送る signal と receipt over kairod: ADR 0071（提案）

どちらも保存・通信の意味を増やすため、承認前に実装しません。
