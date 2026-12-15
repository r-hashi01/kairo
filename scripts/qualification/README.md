# kairod の追加検証

GitHub Issue #12 の、通常のテストより長い検証を再現するための補助です。時間値を CI の合否に使わず、正しさとして固定できた競合だけを通常テストへ移します（ADR 0056）。

2026-11-09 の最初の実測と、そこから見つかった競合は [`docs/qualification-2026-11-09.ja.md`](../../docs/qualification-2026-11-09.ja.md) にあります。

## 組み込み SDK の復旧：判断を一手ずつ（synctest）

`sdk/go/recovery_synctest_test.go`（build tag `qualification`）は、ADR 0062 の待ちモードの契約を確かめます。契約は「復旧で子を見つけても、その子に根からのリプレイが届くまでは、子のアクションを呼び出さない」です（#193）。

```sh
go test -race -tags qualification ./sdk/go -run '^TestSDKRecoveryQualificationUnreachedChildSynctest$' -v
```

- **木：** 根 → 直接の親 → 対象の子 → 子のアクション held。
- **手順：** 最初のプロセスで held がハンドラーの本体に入ったことを確かめてから、そのプロセスを閉じます。同じ owner の次のプロセスが引き継ぎます。親のガードは signal の待ちで、閉じたままにしておけます。
- **`synctest.Wait` の使い方：** 各段階で呼びます。`synctest.Wait` が示すのは、泡の中のほかの goroutine が、泡の中のチャネルや条件、または sleep で待ちに入ったことだけです。そのため、runtime がいま進められる仕事は、どれだけ遅くても進み終えてから次へ進みます。時刻はテストが sleep したときだけ進みます。
- **観測：** 実装が確定させたところで、起きた順に記録します。
  - held の試行の復旧：その記録を含む保存先のトランザクションが、成功して戻ったとき。
  - held の呼び出し：2 つ目のプロセスでの、ハンドラーの本体。
- **契約：**
  - 親のガードが答える前には、どちらも起きない。
  - 答えた後は、子に届いた場合だけ「復旧 → 呼び出し」の順で 1 回起き、根が完了する。届かない場合は 0 回で、根は失敗する。

`KAIRO_QUAL_CHILD_DELAY_MS` を指定すると、子の workflow の実行を読むたびに、実時間でその分だけ待たせます。待たせる側は泡の外で作ったチャネルを使うので、その間 `synctest.Wait` は戻りません。

別の版に当てるには、その版を展開して、このファイルを写してから実行します。

```sh
git worktree add /tmp/kairo-45694c3 45694c3
cp sdk/go/recovery_synctest_test.go /tmp/kairo-45694c3/sdk/go/
(cd /tmp/kairo-45694c3 && KAIRO_QUAL_CHILD_DELAY_MS=1000 go test -race -tags qualification ./sdk/go \
  -run '^TestSDKRecoveryQualificationUnreachedChildSynctest$' -v)
```

| 版 | 遅延 0 | 遅延 1 秒 |
|---|---|---|
| 45694c3（#192 だけ修正） | 失敗：引き継いだ段階で `"held recovered" happened while parent's guard was closed` | 同じ段階で、同じ理由で失敗 |
| 5771c59（#192 と #193 を修正） | 通る | 通る |

5771c59 に、runtime がハンドラーへ手順を渡さない故障を一時的に入れると、`held's attempt never reached its handler in the first process` で失敗します。

## 組み込み SDK の復旧のドメインモデル（#192・#193）

`tla/SdkRecovery.tla` は、待ちモードの非保護のアクションの復旧のモデルです（ADR 0059・0062・0085）。#192 と #193 の両方を、1 つのモデルで説明します。Go の runtime には、#199 の同期と観測を使って当てます。

```sh
scripts/qualification/tlc-sdk-recovery.sh   # 検査し、3 つの軌跡を sdk/testdata/models/recovery/ に書く
go test -race -tags qualification ./sdk/go -run '^TestSDKRecoveryQualificationModel$' -v
```

### 状態

木は、根 → 直接の親 → 対象の子と、子のアクション held です。

| 状態 | 保存されるか | モデル | 実装で見る場所 |
|---|---|---|---|
| 実行と親子 | 保存 | `status` | run の行と `parent` |
| held の試行と、それが外に出ているか | 保存 | `attempt`、`out` | held の実行の状態（`core.DecodeState`、`core.Dispatched`） |
| held のリースの持ち主と期限 | 保存 | `lease`（試行と持ち主）。止まったプロセスの持ち主なら期限切れ | lease の行（act ≠ 0）。同じ owner で開き直すと、前のプロセスの分は期限が切れる |
| 根の駆動のリース | 保存 | `rootLease` | lease の行（act 0）。子のワークフローは持たない |
| 再試行の期限 | 保存 | `retry`、`due` | timer の行と、held のバックオフ |
| 親のガード | 保存 | `guard`（closed・go・nogo） | 親が待つ signal `guard-2` |
| 復旧候補 | p2 のプロセスの中だけ | `batch2`：掃除が読んで、まだ反映していない期限切れのリース | 掃除が `ExpiredLeases` で読んだ行 |
| リプレイの到達 | p2 のプロセスの中だけ | `replay2`（根・親・子）、`reachedAction2`、単独で駆動する子 `alone2` | runtime の `reached` |
| ハンドラーが動かしている試行 | p2 のプロセスの中だけ | `handler2` | ハンドラーの本体 |

### 操作

| モデル | 誰の操作か | Go での当て方と観測点 |
|---|---|---|
| `crash p1` | 環境 | 最初のプロセスを閉じる。閉じる前に、held の試行 1 がハンドラーの本体に入ったことを確かめる |
| `start p2` | 環境 | 同じ owner で開いて始める |
| `sweep-find p2` | 環境 | 掃除が期限切れのリースを読み、保存先で止まった状態（`modelStore.ExpiredLeases`）。最初は `Start` の掃除、2 回目はテストが始める |
| `sweep-apply p2` | 環境 | 止めた掃除を進める（読んだものを反映する） |
| `guard v` | 環境 | 親のガードの signal を送る |
| `elapse` | 環境 | バックオフの分だけ、偽の時計を進める |
| `complete p2` | 環境 | p2 のハンドラーに成功を返させる |
| `replay parent`、`replay child`、`drive child-alone`、`fire p2`、`deliver p2` | runtime | 当てない。実装がすること |

各操作の後には `synctest.Wait` で、泡の中のほかの goroutine が待ちに入るまで待ちます。結果は、確定したところで観測します。

- held の復旧：その記録を含む `WithRun` が成功して戻ったとき。
- 配信：ハンドラーの本体。

### 不変条件

- **`LeaseOfAttemptOut`（#192）：** 外に出ている試行には、その試行の、その dispatch が書いたリースがある。どれだけ遅れて届いた復旧も、これを変えない。
  - Go では、外に出ている試行のリースの Act と試行番号がコアと一致し、ほかにステップのリースがなく、手の前にあった同じ試行の行が変わっていないことを確かめます。
  - 2 つのプロセスは同じ owner なので、モデルの持ち主の区別は、行が変わっていないことで確かめます。
- **`ResumeOnlyFromRoot`（#193）：** p2 で held が復旧または配信されるのは、根からのリプレイが親のガードを通って子に届いた後だけ。
  - Go では、根からのリプレイが実際に子に届いたことを観測し、`held recovered` と `held delivered` がその後にあることを確かめます。ガードの応答だけでは、届いたことになりません。
  - 根の関数は、`Child(parent)` を呼ぶときの context に、テスト専用の印を載せます。親の関数は、その印があってガードを通ったときだけ、`Child(child)` を呼ぶ context に 2 つ目の印を載せます。子のワークフローの context は呼んだ側の context から作られるので、子の関数は、両方の印があるかで「根 → 親 → 子の実際の呼び出しで来たリプレイか」を記録します（`child reached (from the root: true)`）。単独で駆動された子は別の context から始まるので、印を持ちません。
  - テストの一時コピーに注入を入れて確かめました。
    - 親が signal を待っている間に子を単独で駆動して、試行を復旧させる。ガードの応答の後なら許す照合では通りましたが、この照合では正の軌跡が 5 手目で失敗します。
    - 親が動いている間に、子を別の駆動として起こして試行を復旧させる。共有のカウンターで判定する照合では通りましたが、この照合では正の軌跡が 5 手目で失敗します。

### TLC の探索範囲と軌跡

探索範囲は、プロセス 2 つ（p1 が止まり、p2 が引き継ぐ）、試行は最大 2 回、p2 の掃除は 2 回まで、ガードは閉・続ける・続けない、です。

| 設定 | 規則 | 結果 |
|---|---|---|
| `SdkRecovery.cfg` | 修正後の規則 | `TypeOK`・`LeaseOfAttemptOut`・`ResumeOnlyFromRoot` が 78 状態すべてで成り立つ |
| `SdkRecoveryOld192.cfg` | どの結果でもリースを消す | 11 手で `LeaseOfAttemptOut` を破る（`sdk-recovery-old192.json`）。2 回目の掃除が試行 1 のリースを読み、子のリプレイがその試行を復旧して試行 2 が始まった後で、遅れてその復旧を反映する |
| `SdkRecoveryOld193.cfg` | 直接の親を単独で駆動する | 5 手で `ResumeOnlyFromRoot` を破る（`sdk-recovery-old193.json`）。最初の掃除が、子を単独で駆動して試行を復旧する |
| `SdkRecoveryCompletes.cfg` | 修正後の規則 | 正の確認の軌跡（`sdk-recovery-completes.json`）。ガードが続けると答え、試行 2 が p2 のハンドラーに届いて完了する |

Go の検証は、3 つの軌跡と、同じ環境の操作から作る固定シードの列（30 列、`KAIRO_MODEL_SEEDS` で変更）を当てます。3 つの軌跡は名前で指定していて、どれかが欠けると失敗します。#192 の旧規則を検出するのは固定の反例だけなので、反例のファイルを外して通ることがないようにしています。

- 失敗したときは、操作列と、最初に破った手と条件を出します。
- 最後に、ガードが続けるなら、1 つの試行が p2 のハンドラーに届いて根が `"ok"` で完了することを確かめます。続けないなら、どの試行も届かず根が失敗することを確かめます。

| 版 | old192 の軌跡 | old193 の軌跡 | 正の軌跡 | シード |
|---|---|---|---|---|
| main（a669cf3、修正後） | 通る | 通る | 通る | 通る |
| main + #192 の旧規則（どの結果でもリースを消す） | **11 手目 `sweep-apply` で `LeaseOfAttemptOut`**（試行 2 のリースが消える） | 通る | 通る | 通る |
| main + #193 の旧規則（待ちモードで直接の親を再駆動） | 4 手目で `ResumeOnlyFromRoot` | **4 手目 `sweep-apply` で `ResumeOnlyFromRoot`**（ガードが答える前に試行を復旧） | 4 手目で `ResumeOnlyFromRoot` | 失敗 |
| 45694c3（#193 の旧規則の実物） | 同上 | 同上 | 同上 | 失敗 |

- #193 の旧規則は、子の読み出しを 1 秒遅らせても（`KAIRO_QUAL_CHILD_DELAY_MS=1000`）、同じ手で同じ理由で失敗します。
- 固定シードの 30 列は、#192 の旧規則を見つけませんでした。2 回目の掃除を含む決まった順が要るためで、この故障は TLC の反例が検出します。

## 組み込み SDK の実行の世代のドメインモデル（ADR 0097、#204）

`tla/SdkGeneration.tla` は、同じ ID の実行を世代で分けるモデルです（ADR 0054・0062・0097）。サスペンドモードの非保護のアクションに絞っています。#204 と、その修正のレビューで見つかった 2 つの不具合を、1 つのモデルで説明します。

```sh
scripts/qualification/tlc-sdk-generation.sh   # 検査し、4 つの軌跡を sdk/testdata/models/generation/ に書く
go test -race -tags qualification ./sdk/go -run '^TestSDKGenerationQualificationModel$' -v
```

### 状態

ワークフロー w が、アクション c を呼びます。

- **旧実行（世代 1）：** プロセス A が動かします。c のハンドラーは実行の終わりの後も動き続けます。A の w の駆動は c のところで止まり、c への到達の印を持ったままです。
- **新しい実行（世代 2）：** 旧実行は取り消され、保持期間の後に木ごと消されます（ADR 0054）。その後、プロセス B が、A にない版の w で同じ ID の実行を作ります。A は世代 2 をリプレイできません。B の再投入は 1 回だけです（モデルは、同じ ID の実行を 2 つに限っています）。
- **A に残るもの：** 遅れた結果（`late-outcome`）、掃除（`sweep`）、旧実行の駆動の再開（`resume-drive`）。B は止まる（`stop`）ことも、ハンドラーを完了させる（`complete`）こともあります。

### 不変条件

| 不変条件 | 内容 |
|---|---|
| `LateWorkChangesNoOtherRun` | A に残る旧実行の処理が、ほかの実行の行を変えない（#204） |
| `AdvanceOnlyReached` | 世代 2 の c は、世代 2 のリプレイが到達したときだけ A で進む（レビューで見つかった 1 件目：到達の印が RunID だけで、旧世代の印で新しい世代が進んだ） |
| `NoRunMadeByAnEarlierDrive` | 旧実行の駆動が、削除された ID に実行を作らない（2 件目：作成の後で世代を読んでいたので、作ってから違いに気づいた） |

| 設定 | 規則 | 結果 |
|---|---|---|
| `SdkGeneration.cfg` | 修正後の規則 | `TypeOK`・`GenerationsApart`（上の 3 つ）が 60 状態すべてで成り立つ |
| `SdkGenerationOld204.cfg` | 結果を (ID, 活性化, 試行) だけで適用する | 4 手で `LateWorkChangesNoOtherRun` を破る（`sdk-generation-old204.json`）。取り消し、削除、B の再投入の後、A の遅れた結果が世代 2 の c を完了させる |
| `SdkGenerationOldReach.cfg` | 到達の印を子の ID だけで持つ | 5 手で `AdvanceOnlyReached` を破る（`sdk-generation-oldreach.json`）。B が止まった後、A の掃除が旧世代の印で世代 2 の c を復旧する |
| `SdkGenerationOldMake.cfg` | 駆動が作成のトランザクションで存在と世代を確かめない | 4 手で `NoRunMadeByAnEarlierDrive` を破る（`sdk-generation-oldmake.json`）。削除の後、旧実行の駆動が w を作り直す |
| `SdkGenerationCompletes.cfg` | 修正後の規則 | 正の確認の軌跡（`sdk-generation-completes.json`）。B の世代 2 が完了する |

### Go での再生

- **何を当てるか：** 4 つの軌跡と、同じ環境の操作から作る固定シードの列（30 列、`KAIRO_MODEL_SEEDS` で変更）。4 つの軌跡は名前で指定していて、どれかが欠けると失敗します。
- **確かめ方：** A の操作のたびに保存先の行を前後で比べ、次の 3 点を確かめます。
  - 旧実行の木の世代でない行（状態、イベントの数、借用、timer）が変わらない。
  - 旧実行の木の世代でない行が消えない。
  - 行が増えない。
- **`resume-drive` の扱い：** 旧実行の世代と駆動の借用のトークンを持たせて、駆動を始め直します。
- **シードの扱い：** モデルが許さない操作は飛ばします。B の再投入も、モデルと同じく 1 回だけです。

| 版 | old204 | oldreach | oldmake | 正の軌跡 | シード |
|---|---|---|---|---|---|
| main（f75d848、修正後） | 通る | 通る | 通る | 通る | 通る（30 列、138 手。`KAIRO_MODEL_SEEDS=1000` で 4422 手、`-race` 付き） |
| main + 世代の比較を外す | **4 手目 `late-outcome` で失敗**（世代 2 の c が完了する） | 通る | 通る | 通る | 通る |
| main + 到達の印を子の ID だけで持つ | 通る | **5 手目 `sweep` で失敗**（世代 2 の c のイベントが増える） | 通る | 通る | 通る |
| main + 駆動の作成で既存の世代を渡さない | 通る | 通る | **4 手目 `resume-drive` で失敗**（w が作られる） | 通る | 失敗 |

- **行の削除の検出：** 遅れた結果が届いたときに今の実行の行を消す故障を一時的に入れると、old204 の軌跡が 4 手目 `late-outcome` で「行が消えた」として失敗します。シードの一部も失敗します。
- **シードが見つけたもの：** 30 列が見つけたのは、駆動による作り直しだけでした。ほかの 2 つは、取り消し・削除・再投入の決まった順が要ります。これらは TLC の反例が検出します。

### TypeScript と Python での再生

同じ 4 つの軌跡とシードを、TypeScript（`sdk/ts/src/generation-model.test.ts`）と Python（`sdk/python/tests/test_generation_model.py`）の実装でも再生します。

- **作り：** 世界、8 つの操作、有効の条件（B の再投入は 1 回）、3 つの確かめ方は Go と同じです。
- **流す条件：** `KAIRO_QUALIFICATION=1` のときだけ流れます（Go の `qualification` タグに当たります）。
- **PostgreSQL：** `KAIRO_SDK_PG_DSN` を付けると、PostgreSQL でも流れます（TypeScript は `KAIRO_SDK_PG_MODULE` も要ります）。
- **Go との違い：**
  - 待ち方は、`synctest.Wait` の代わりに、条件がそろうまで待ちます。
  - 取り消しは、ワークフローを動かさない 3 つ目のプロセスから出します。閉じたプロセスは、保存先も閉じているためです。
  - 保存先から生存の印（ADR 0086）と決着の通知を外します。Go の MemStore にはどちらもないので、借用が切れるのは時刻だけになります。
  - シードの乱数は言語ごとに違うので、シードが作る操作の列は Go と同じではありません。

旧い規則を 1 つずつ戻すと、どちらの言語でも、Go と同じ軌跡が同じ手で落ちます。

| 戻したもの | TypeScript | Python |
|---|---|---|
| 世代の比較を外す | old204 が 4 手目 `late-outcome` で失敗 | 同じ |
| 到達の印を子の ID だけで持つ | oldreach が 5 手目 `sweep` で失敗 | 同じ |
| 駆動の作成で既存の世代を渡さない | oldmake が 4 手目 `resume-drive` で失敗。シードも失敗 | 同じ |
| 故障の注入：遅れた結果が今の実行の行を消す | old204 が 4 手目 `late-outcome` で、行が消えたとして失敗 | 同じ |

- シード 1000 列も、TypeScript（4354 手）と Python（4455 手）の両方で、SQLite で通りました。
- 行を消す故障では、Go と違い、シード 30 列は落ちませんでした。シードの乱数が言語ごとに違うためです。この故障は、old204 の軌跡が検出します。

## 3 つの SDK に共通の検証（`sdk-models.sh`）

```sh
scripts/qualification/sdk-models.sh            # TLC と、すべての SDK の再生
scripts/qualification/sdk-models.sh go ts      # 一部の SDK だけ
KAIRO_SDK_PG_DSN=... KAIRO_SDK_PG_MODULE=... KAIRO_PYTHON=... scripts/qualification/sdk-models.sh
```

- **TLC：** 各モデル（`SdkRecovery`、`SdkGeneration`）を 1 回だけ検査し、軌跡を一時的な場所に書きます。検証は、リポジトリの中を何も書き換えません。
- **軌跡の照合：** 一時的な場所の軌跡と、`sdk/testdata/models/` に置いた軌跡が違えば失敗します。
- **軌跡の書き直し：** 検証とは別の操作です。モデルを変えたら、`tlc-sdk-recovery.sh` と `tlc-sdk-generation.sh` を引数なしで流して `sdk/testdata/models/` に書き直し、コミットします。
- **再生が実行されなければ失敗：** 名前を挙げた（または既定のすべての）SDK が、再生を 1 つも実行しなければ失敗します。テストがすべて飛ばされた場合も、対象のテストが 0 件だった場合も同じです。`KAIRO_SDK_PG_DSN` を付けたときは、TypeScript と Python の PostgreSQL での再生も実行されなければ失敗します。
- **各 SDK の再生：** 各 SDK が、自分の受け持つモデルの軌跡を再生します。
  - Go は、復旧と世代の 2 つのモデルを受け持ちます。
  - TypeScript と Python は、世代のモデルを受け持ちます。
- **SDK の足し方：** `run_<sdk>` の関数と、受け持つモデルの一覧を 1 つずつ足すだけです（ADR 0098 の Rust の SDK も、この形で足します）。
- **軌跡の置き場所：** 軌跡は言語に依らないので、`sdk/testdata/models/` に置きます。呼び出しの ID の正解（`sdk/testdata/callids.jsonl`）と同じ扱いです。

## 入力の照合用ダイジェストを 4 つの SDK でそろえる（`sdk-digests.sh`、ADR 0099）

入力の正規形と照合用ダイジェスト（ADR 0099 の決定項 3・6）が、Go・TypeScript・Python・Rust の SDK で一致することを確かめます。

```sh
scripts/qualification/sdk-digests.sh                 # 既定：シード 1、5000 件、4 つの SDK
scripts/qualification/sdk-digests.sh go rust         # 一部の SDK だけ
KAIRO_DIGEST_SEED=7 KAIRO_DIGEST_COUNT=20000 scripts/qualification/sdk-digests.sh
```

- **確かめること：**
  - 同じ JSON テキストと依頼に対して、各 SDK が返す正規形とダイジェスト、または拒むときの誤りの種類が、すべての SDK で一致する。
  - 答えが値から決まる例では、各 SDK の答えがその答えと一致する。
- **例の作り方：** `sdk-digests-cases.py` が、固定のシードから例を作ります。
  - JSON の値を作り、いろいろな書き方で書きます。書き方は、空白、キーの順、文字のエスケープ、数の小数点と指数の位置（末尾の 0、指数への移し替え）を変えます。2^53 を超える整数、±10^15 の境界の指数も含めます。
  - 一部の例は、わざと壊します。
    - 重複キー、対になっていないサロゲートのエスケープ、範囲外の指数：誤りの種類も決まるので、答えと照合します。
    - でたらめな編集（文字を消す・足す・置き換える、途中で切る）：JSON かどうかも決まらないので、すべての SDK の答えが同じであることだけを確かめます。
  - 依頼（kind・name・destination）も乱数で作ります。kind は `workflow`・`action`・`wait` とそれ以外の文字列、name と destination には NUL・引用符・BMP 外の文字を含めます。destination は `null` か文字列（空文字列を含む）です。
  - 一部の依頼には、サロゲート（単独のもの、対になったもの）と U+FFFD を混ぜます。サロゲートを含む項目は、JSON の文字列の代わりに `utf16`（UTF-16 の単位の列）で渡します。Go の JSON の読み込みは単独のサロゲートを U+FFFD に変え、Rust の serde_json は読み込みを拒むためです。対になっていないサロゲートを含む依頼の答えは、入力によらず `error request_not_unicode` です。Rust の driver は、`String::from_utf16` が失敗したことをこの答えとして書きます（`&str` は、こうした値を持てないため）。
- **件数とシード：** `KAIRO_DIGEST_COUNT`（既定 5000）と `KAIRO_DIGEST_SEED`（既定 1）で変えます。Python は `KAIRO_PYTHON`（既定 `python3`）で選びます。
- **各 SDK の答え：** 各 SDK のテストの中にある driver（環境変数 `KAIRO_DIGEST_CASES` と `KAIRO_DIGEST_OUT` があるときだけ動く）が、1 例 1 行で書きます。答えは `ok <ダイジェスト> <正規形>` か `error <誤りの種類>` です。名前を挙げた SDK の driver が動かなかったとき、答えの行数が例の数と違うときは失敗します。
- **SDK の足し方：** `run_<sdk>` の関数と、`sdks` の名前を 1 つずつ足します。

### 正解データ（`sdk/testdata/digests.jsonl`）

各 SDK の単体テストは、言語共通の正解データ `sdk/testdata/digests.jsonl` の全行を読み、正規形・ダイジェスト・誤りの種類を照合します。行の形は次の 3 つです。

```json
{"kind":"workflow","name":"order","destination":null,"input":"{\"b\":1,\"a\":2}","canonical":"{\"a\":2,\"b\":1}","digest":"…"}
{"input":"{\"a\":1,\"a\":2}","error":"duplicate_key"}
{"kind":"workflow","name":"order","destination":null,"utf16":{"name":[55296]},"input":"1","error":"request_not_unicode"}
```

- `input` は、JSON のテキストを文字列として持ちます。
- 依頼の項目は、`utf16` に UTF-16 の単位の列で書くこともできます（例：`"utf16":{"name":[55296]}`）。対になっていないサロゲートは、この形でしか書けません。
- 入力の誤りの種類は `invalid_json`・`duplicate_key`・`lone_surrogate`・`exponent_out_of_range` の 4 つです。依頼（kind・name・destination）が Unicode のテキストでなければ、`request_not_unicode` です。どれも、すべての SDK で同じ名前です。kind のない行は入力だけを検査し、kind のある行は依頼も含めて検査します。依頼は入力より先に検査します。
- ダイジェストは、JSON の配列のテキスト `[<kind>,<name>,<destination>,<正規形>]` の SHA-256 で、小文字 16 進の 64 文字です。
  - kind・name・destination は、`JSON.stringify` と同じ書き方の文字列にします。destination は、宛先がなければ `null` です。
  - 区切りの空白は入れません。
  - 呼び出しの ID（`sdk/testdata/callids.jsonl`）とは別のものです。

## 複数 process の qualification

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
