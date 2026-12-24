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

### Rust での再生（ADR 0098 の決定項 7 の 4）

Rust の SDK（`sdk/rust/tests/models.rs`）は、世代と復旧の 2 つのモデルを再生します。軌跡は 7 本（世代 4、復旧 3）で、両方のモデルの固定シードも流します。実行の同一性のモデル（ADR 0099）の再生は、下の「範囲」にあります。

- **流す条件：** `KAIRO_QUALIFICATION=1` のときだけ流れます。
- **世界：** 世代のモデルは Go の `TestSDKGenerationQualificationModel` と、復旧のモデルは `TestSDKRecoveryQualificationModel` と同じです。
- **待ち方：** 1 本の軌跡、1 列のシードごとに、時刻を止めた tokio の runtime を作ります。Go の synctest の bubble に当たるものです。
- **Go との違い：**
  - held のバックオフと elapse は、1 分と 2 分です（Go は 1ms と 10ms）。待ち方が時計を 1ms 進めるためです。
  - 外に出ている試行の番号は、記録したイベントをコアに当て直して求めます。`kairo.wasm` に状態を読む関数がないためです。

旧い規則を 1 つずつ戻すと、Go と同じ軌跡が同じ手で落ちます。

| 戻したもの | 落ちる軌跡 |
|---|---|
| 世代の比較を外す | old204 が 4 手目 `late-outcome` で失敗。世代のシードも失敗 |
| 到達の印を子の ID だけで持つ | oldreach が 5 手目 `sweep` で失敗 |
| 駆動の作成で既存の世代を渡さない | oldmake が 4 手目 `resume-drive` で失敗。世代のシードも失敗 |
| 故障の注入：遅れた結果が今の実行の行を消す | old204 が 4 手目 `late-outcome` で、行が消えたとして失敗。世代のシードも失敗 |
| #192 の旧規則（どの結果でも借用を終わらせる） | old192 が 11 手目 `sweep-apply` で `LeaseOfAttemptOut` |
| #193 の旧規則（待ちモードで直接の親を単独で再駆動） | old193 が 4 手目 `sweep-apply` で `ResumeOnlyFromRoot`。old192・正の軌跡・復旧のシードも失敗 |

- **シード 1000 列：** 世代のモデルが 4491 手、復旧のモデルが 5501 手で通りました。
- **復旧のモデル：** 独立した実装（Rust）で、#192 と #193 の反例をはじめて再生しました。Go と同じ結果になりました。

## 実行の同一性のドメインモデル（ADR 0097・0099）

`tla/SdkRunIdentity.tla` は、実行の同一性を 3 つに分けて識別するモデルです。

| 識別するもの | 手段 |
|---|---|
| どの実行か | RunID と世代（ADR 0097） |
| どの呼び出しか | 呼び出しの ID（ADR 0049。規則は変えない） |
| 同じ依頼か | 数の情報を失わない正規形のダイジェスト（ADR 0099 の決定項 6） |

ADR 0099 の決定項 4 の 4 つの不変条件を、1 つのモデルで同時に検査します。

```sh
scripts/qualification/tlc-sdk-identity.sh   # 検査し、21 本の軌跡を sdk/testdata/models/identity/ に書く
```

### 状態

- **ワークフロー W：** 版 v1 では、入力が大きいとき（big）に人の承認を待ちます。版 v2 と小さい入力（small）では待ちません。その後、入力で支払い P（実の作用）を呼び、P の結果で完了します。
- **呼び出しの ID の衝突：** 9007199254740992（big1）と 9007199254740993（big2）は、呼び出しの ID の正規形では区別できず、同じ枠 "big" になります。ダイジェストは両者を区別します。モデルでは、入力のダイジェストを入力そのもので表します。
- **始まり：** W の実行 1（v1、big1）が動いています。
- **環境の操作：**

| 操作 | 内容 |
|---|---|
| `submit`・`check` | 2 つの投入者が、`Reqs` のどれかの依頼で、W の ID を 1 回ずつ投入する。kairod を通すと、投入（既存の世代を知るか、実行を作る）と開始時の情報の照合は別の操作になる。埋め込み SDK では 1 つのトランザクションで、その振る舞いはモデルに含まれる。同時に投入すると、一方が実行を作り、他方が照合する |
| `foreign` | P の呼び出しの ID に、外から big2 で実行を作る（親の明示。ADR 0065）。呼び出しの ID の衝突 |
| `corrupt` | 新しい形式の、終わった呼び出しの記録が、ダイジェストを失う |
| `restart` | プロセスが再起動する。駆動は失われ、ハンドラーの作用は続く。終わった呼び出しの入力は読めない（kairod の終了マーカーは入力を持たない。ADR 0080） |
| `return` | 実行を作った、または合流した投入者が、W の実行が終わった後に結果を受け取る。`Run` の利用者が受け取るもの |
| `cancel`・`remove` | 実行 1 が終わり、木が消される。その後、投入者が実行 2 を作れる。kairod を通した照合の途中で世代が入れ替わり、実行 1 の木のハンドラーが遅れて戻る。照合（合流）と結果の返却の間でも世代が入れ替わる。これは埋め込み SDK でも起きる |

- **旧い形式からの始まり（`LegacyStart`）：** 実行 1 はダイジェストの前に始まり、P は旧い形式の記録（ダイジェストも入力もない）で終わっています。その後、更新して再起動し、リプレイが P に到達します。

### 決定規則・観測した事実・不変条件

モデルは、次の 3 つを分けています。決定規則を誤らせても、不変条件が事実から独立に違反を見つけられるようにするためです。

| 層 | 中身 |
|---|---|
| 決定規則 | 実装がどう判断するか（下の定数） |
| 観測した事実 | 実際に何が起きたか。合流（`joins`：投入で見た世代、照合した世代、入力）、拒否（`refusals`：同じく、と、実行に属する状態（行、呼び出しと結果、承認、駆動、動いているハンドラー）が操作の前後で変わったか）、呼び出しの記録の読み（`reads`：読んだ駆動の入力、記録の形式・ダイジェスト・読める入力・作られた入力、取ったか、その記録が操作の前後で変わったか）、支払い（`pays`：版、入力、承認の後か）、結果の適用（`applies`：どの呼び出しの結果を、どの呼び出しに）、結果の返却（`returns`：投入者が作った・合流した世代と、結果を返した実行の世代） |
| 不変条件 | 事実を、真実（各実行の開始時の依頼、各記録が作られた入力）に照らして判定する。決定規則（`Verdict` など）は参照しない |

### 不変条件

| 不変条件 | 内容 |
|---|---|
| `StartInfoKept` | 開始時の情報の不変性。実行の支払いは、開始時の版と入力で出て、開始時の版と入力が承認を要するなら、承認の後にだけ出る |
| `ResubmissionConsistent` | 再投入の整合性。合流は、開始時の入力が同じ実行にだけ起こる。同じ世代で入力も同じ投入は拒まれない。拒否は、実行に属する状態を何も変えない。駆動が取らなかった記録は、変わらない。駆動が取る記録は、新しい形式でダイジェストが壊れておらず駆動の入力と同じものか、旧い形式と確認できた記録（読める入力があれば、それが同じもの）だけ |
| `GenerationsApart` | 世代の分離。合流は、投入で見た世代と照合した世代が同じときだけ起こる。駆動は、自分の実行の呼び出しだけを取る。結果は、それを生んだ呼び出しにだけ適用される。投入者に返る結果は、その投入者が作った、または合流した世代のものだけ |
| `ConfirmedResultReused` | 確定結果の再利用。実行の支払いは 1 回だけ出る。自分の実行の呼び出しで、自分の入力で作られ、ダイジェストで確かめられる（または旧い形式と確認できた）記録で、駆動は止まらない |

### 規則と反例

規則は、決めたとおりのとき TRUE です。1 つだけ FALSE にすると、旧い規則か、退けた案か、誤った実装に戻ります。環境の 2 つの切り替え（`ForeignRun`：外からの実行を含める、`StartInputOnly`：投入者は実行 1 の開始時の入力だけを送る）は、反例が「違う入力」に頼れないようにするためのものです。

| 設定 | 戻す規則 | 結果 |
|---|---|---|
| `SdkRunIdentity.cfg` | なし | `TypeOK`・`RunIdentity`（4 つすべて）が 1,768,209 状態で成り立つ |
| `SdkRunIdentityLegacy.cfg` | なし（旧い形式からの始まり） | 同じく 86,819 状態で成り立つ |
| `SdkRunIdentityNoKeepStart.cfg` | 再投入が、自分の依頼で実行を駆動する（#211 で見つかった、4 SDK に共通の不具合） | 4 手で `StartInfoKept` を破る。版だけ違う再投入（v2）が合流し、承認を待たずに支払う |
| `SdkRunIdentityNoCheckResubmit.cfg` | 再投入を照合しない | 2 手で `ResubmissionConsistent` を破る。big2 の再投入が big1 の実行に合流する |
| `SdkRunIdentityNoLossless.cfg` | 呼び出しの ID の正規形で比べる | 2 手で `ResubmissionConsistent` を破る。big2 が big1 と一致したことになる |
| `SdkRunIdentityNoVersionOnlyJoins.cfg` | 版も比べる | 2 手で `ResubmissionConsistent` を破る。版だけ違う同じ入力の再投入が拒まれる |
| `SdkRunIdentityNoRefuseLeavesRun.cfg` | 再投入を拒むときに、見つけた実行を取り消す（#214 の再レビューで注入した故障） | 2 手で `ResubmissionConsistent` を破る。big2 の再投入が拒まれ、同時に big1 の実行が取り消される |
| `SdkRunIdentityNoCheckCall.cfg` | 既存の呼び出しを、ID だけで取る | 4 手で `ResubmissionConsistent` を破る。外から big2 で作られた P を、big1 の実行が取る |
| `SdkRunIdentityNoKeepDigest.cfg` | 未完了の実行の入力だけで照合する（#213 で退けた案） | 8 手で `ConfirmedResultReused` を破る。支払いの後に再起動すると、リプレイが終わった P を照合できずに止まる |
| `SdkRunIdentityNoSameGen.cfg` | kairod を通した照合で、世代を確かめない | 5 手で `GenerationsApart` を破る。投入が世代 1 を見た後、世代 2 の情報との照合で合流する |
| `SdkRunIdentityNoSameGenAlways.cfg` | 世代は、入力が違うときだけ確かめる | 5 手で `GenerationsApart` を破る |
| `SdkRunIdentityNoSameGenAlwaysSameInput.cfg` | 同上（投入者は開始時の入力だけ） | 5 手で `GenerationsApart` を破る。世代 1 と世代 2 がどちらも big1 で、世代 2 の情報で世代 1 への合流を認める（#214 のレビューの P1-1） |
| `SdkRunIdentityNoLostIsUnverifiable.cfg` | 新しい形式でダイジェストが失われた記録を、矛盾がないとして取る | 6 手で `ResubmissionConsistent` を破る |
| `SdkRunIdentityNoLostIsUnverifiableOwn.cfg` | 同上（外からの実行なし） | 9 手で `ResubmissionConsistent` を破る。自分の P のダイジェストが壊れ、再起動の後のリプレイが、入力は同じでも照合できない記録を取る（#214 のレビューの P1-2） |
| `SdkRunIdentityNoLegacyByFormat.cfg` | ダイジェストがなければ、形式によらず旧い記録の例外を当てる | 6 手で `ResubmissionConsistent` を破る |
| `SdkRunIdentityNoLegacyException.cfg` | 旧い形式の記録を照合不能とする | 3 手で `ConfirmedResultReused` を破る。更新の後のリプレイが、旧い形式の P で止まる |
| `SdkRunIdentityNoStopUnverifiable.cfg` | 不一致や照合不能のとき、呼び出しを作り直す | 9 手で `ConfirmedResultReused` を破る。P のダイジェストが壊れた後、再起動したリプレイが支払いをもう一度出す |
| `SdkRunIdentityNoStopUnverifiableForeign.cfg` | 同上（再投入の整合性で判定） | 4 手で `ResubmissionConsistent` を破る。外から big2 で作られた P を、big1 の駆動が取らずに作り直し、外の実行の呼び出しを書き換える |
| `SdkRunIdentityNoCheckGen.cfg` | ハンドラーの結果を、枠の呼び出しに適用する（ADR 0097 の前の規則） | 7 手で `GenerationsApart` を破る。実行 1 の木のハンドラーが、削除と実行 2 の作成の後に戻り、実行 2 の P を完了させる |
| `SdkRunIdentityNoCheckReturnGen.cfg` | 投入者に、そこにある W の実行の結果を返す（世代を確かめない。#216 のレビューの P1-1） | 10 手で `GenerationsApart` を破る。s2 が世代 1 に合流した後、世代 1 が取り消されて消え、s3 が作った世代 2 が完了し、s2 に世代 2 の結果が返る |
| `SdkRunIdentityNoCheckReturnGenSameInput.cfg` | 同上（投入者は開始時の入力だけ） | 10 手で `GenerationsApart` を破る。世代 2 も big1（版 v2）で、入力が同じでも別の実行の結果が返る |
| `SdkRunIdentityCompletes.cfg` | なし | 正の確認の軌跡（`sdk-identity-completes.json`）。承認、支払い、再起動の後、リプレイが終わった P の結果を使って完了する |
| `SdkRunIdentityCompletesLegacy.cfg` | なし（旧い形式からの始まり） | 正の確認の軌跡（`sdk-identity-completes-legacy.json`）。更新の後、リプレイが旧い形式の P の結果を使って完了する |

- **不変条件の検出力：** 古い不変条件を、同じ事実の上に置いて流すと、次の変異は違反なしで検査を終えます。今の不変条件は、どれも反例を出します。
  - 4ae94e3 の不変条件（合流は入力だけ、取った記録は作られた入力だけで判定）：`NoSameGenAlwaysSameInput`・`NoLostIsUnverifiableOwn`・`NoVersionOnlyJoins`
  - ebf6160 の不変条件（拒否と取らなかった読みの前後を比べない）：`NoRefuseLeavesRun`（すべての不変条件で）、`NoStopUnverifiableForeign`（`ResubmissionConsistent` で。前は、自分の呼び出しを作り直したときの 2 回目の支払いでしか見つからなかった）
  - a0b45bb の不変条件（結果の返却を事実にしない）：`NoCheckReturnGen`。返却の条件だけを外した `RunIdentity` では、1,493,425 状態で違反なしに終わる

### 範囲

- 再生は、Go・TypeScript・Python・Rust の SDK（埋め込み）がつないでいます（`sdk/go/identity_model_test.go`、`sdk/ts/src/identity-model.test.ts`、`sdk/python/tests/test_identity_model.py`、`sdk/rust/tests/models/identity.rs`）。
  - TypeScript の数は 9007199254740993（big2）を持てません。投入は入力を `JSON.rawJSON` で正確なテキストとして渡し、W の関数は、駆動する実行の行から入力のテキストを読み、与えられた値がその数であることを確かめてから、そのテキストで P を呼びます（Go の `json.Number` と同じく、数を失わない関数）。再生は SQLite（メモリ）で、2 つのプロセスが 1 つの接続を共有します。
  - Python には synctest がありません。「すべての処理が待ちに入った」ことは、イベントループに実行を待つ処理が数ターン続けてなく、近いうちに期限の来るタイマーもなく、手順のスレッドがゲートで止まったハンドラーのものだけであることで確かめます。その時点で結果が返っていなければ、時刻の上限によらずに失敗にします。保存先は SQLite のファイルです（Go はメモリの保存先だけで再生します）。
  - Rust は Go と同じ写し方で、21 本と固定シードを再生します。
- 埋め込み SDK は、終わった呼び出しの入力を木を消すまで持ち、投入と照合は 1 つのトランザクションです。そのため、`NoKeepDigest`・`NoSameGen`・`NoSameGenAlways`（2 本）と、旧い形式の記録の 2 本（`NoLegacyException`・`CompletesLegacy`）は、kairod に接続する形の軌跡です。
  - 世代の入れ替わりのすべてが kairod に固有なのではありません。照合（合流）と結果の返却の間の入れ替わり（`NoCheckReturnGen` の 2 本）は、埋め込み SDK でも起きます。投入と照合が 1 つのトランザクションでも、結果の取得と返却はその後に行うためです。埋め込み SDK の再生でも、この 2 本の契約を検証します。
  - Go・TypeScript・Python の再生では、これらも埋め込みでの写し（再起動で入力を失わない、投入と照合を `submit` で 1 度に行う、旧い形式の記録は入力を持つ）で流し、4 つの不変条件が成り立つことを確かめます。破られる契約（終了マーカーだけが残る記録、送信と読み出しの間の世代の確認）の検証は、kairod に接続する形（段階 4）で行います。
  - `NoKeepStart` の最後の操作（`reach 1`）は、決めた規則では有効になりません。実行は、開始時の入力が求める承認を待ちます。
- モデルは、同じ ID の実行を 2 つまでに、投入者を 2 つに、環境の操作をそれぞれ 1 回に限っています。
- **事実のうち、変異で確かめていないもの：** 駆動が自分の実行の呼び出しだけを取ること（`GenerationsApart` の 2 つ目）は、どの変異でも破れません。木の削除が呼び出しを一緒に消すので、モデルの中では起こりません。防御として残しています。
- **進行性は検査しない：** 照合できないときに、止まらずに待ち続ける規則は見つけられません。進行性のモデル検査は、別の検証課題として扱います。
- **SDK の性質テストにつなぐとき：** 「拒否が実行を変えない」は、モデルでは実行に属する状態全体を操作の前後で比べています。SDK では、これに借用・timer・子の追加と削除も含め、対象の操作のトランザクションの境界で比べます。独立して動くほかの処理による正当な変更と、区別するためです。
  - **拒否の範囲：** モデルの W には親がありません。SDK では、外から親を付けた再投入（ADR 0065）で、親の所属が違うために拒む場合も、同じく何も変えません。世代の採用（ADR 0097）も含みます。
  - **未確定のトランザクション：** モデルは、1 つの操作を 1 つの不可分な遷移として扱います。SDK では、確定していないトランザクションの中の状態が、ほかの駆動の判断に影響しないことを確かめます。たとえば、親のリプレイによる到達の印（ADR 0062）は、コミットが成功した後にだけ、ほかの駆動から見えるようにします。
  - **読み取り専用の評価（Replay）：** 読み出しの途中で同じ ID の実行が作り直されても、根の世代を固定し、呼び出しの親の世代まで照合します。違う世代の記録を組み合わせて結果を作りません。
### 各 SDK の実装の検証（ADR 0099 の段階 3）

4 つの SDK の実装を、同じドメインモデルから、互いに独立に検証します。

**正しさの根拠：** どの SDK の実装も、ほかの SDK の実装を正解にはしません。先に実装した Go にも、まだ見つかっていない誤りがあり得ます。

| 検証の対象 | 正しさの根拠 |
|---|---|
| ドメインモデル | ADR 0097・0099 と、4 つの不変条件（`docs/domain-model.ja.md`） |
| 状態遷移 | `tla/SdkRunIdentity.tla` と TLC |
| 実装 | 共通の軌跡の再生と、性質テスト |
| テストの検出力 | 修正を戻す変異 |
| 言語間の互換性 | 共通の正解データ（`sdk/testdata/`）と、同じ保存先の相互の引き継ぎ |

- **矛盾の扱い：**
  - **実装と ADR・モデルが食い違うとき：** 実装を直します。
  - **モデルに誤りがあると考えられるとき：** 実装に合わせてモデルを変えず、レビューに挙げます。
- **細部の置き場所：** 保存形式（`input_digest_version`・`input_digest` の 2 列と、照合の表）、誤りの種類、照合の場所、到達の公開の順序は、ADR 0099 の「実装で詰めた詳細」にあります。各 SDK は、そこに従います。

#### 受け入れ条件

1. **共通の軌跡の再生：** `sdk/testdata/models/identity/` の軌跡を、その SDK の実装で再生します（`sdk-models.sh`）。
   - 各操作の後で、4 つの不変条件を保存先の観測で確かめます。
   - 結果を返すべき時点で返らない実装は、時刻の上限に頼らずに失敗にします。すべての処理が待ちに入ったことを確かめてから判定します（Go は `synctest.Wait`）。
2. **場面のテスト：** 次の場面を、メモリの保存先と SQLite で確かめます。PostgreSQL は CI で確かめます。
   - 同時の投入
   - 承認待ちの迂回
   - 違う整数による呼び出しの ID の衝突
   - 世代の入れ替わり
   - 完了した実の作用の再利用
   - 前の形式の行と、照合不能の 4 通り
   - 駆動は開始時の入力だけで動く
   - 拒否の前後で、実行の木の保存先の状態全体が等しい。状態全体とは、行の全列、イベント、タイマー、駆動を含むリース、子の追加と削除で、トランザクションの境界で比べます
3. **故障の回帰：** 下の故障の一覧のそれぞれを、その SDK のテストで検出します。
4. **検出力：** 各修正を戻すと、対応するテストが落ちることを確かめます。故障を入れたときも、テストは止まらずに、理由を付けて落ちます。
5. **テストの頑健さ：** 最初の駆動が求めた再試行は、`Run` の駆動と並行して、同じ実行を駆動することがあります。そのため、どの駆動が照合・到達したかは、時刻や回数ではなく、保存先に渡る文脈で特定します。

#### 軌跡の再生

表の「再生」と「部分」を区別します。

| 表記 | 意味 |
|---|---|
| 再生 | 軌跡の契約を、その SDK でそのまま確かめる。規則を外した実装で、軌跡が落ちる |
| 部分（埋め込みの写し。契約は段階 4） | kairod に接続する形の契約の反例を、埋め込みの写しで流し、4 つの不変条件が成り立つことだけを確かめる。破られる契約そのもの（終了マーカーだけが残る記録、送信と読み出しの間の世代の確認）は、まだ確かめていない。kairod に接続する形の実装（ADR 0099 の段階 4）で確かめる |
| 未 | まだ再生をつないでいない |

- **Rust：** 保存先はメモリだけです。SQLite・PostgreSQL の保存先と、ほかの SDK との保存先の共有（相互の引き継ぎ）は、Rust の段階 4（ADR 0098）で確かめます。それまでは、場面のテストと故障の回帰を、メモリの保存先でだけ確かめます。
- **軌跡の再生では検出しない故障：** モデルは、1 つの操作を不可分な遷移として扱い、Replay の操作を持ちません。また、合流は同じ入力のときだけ起きます。そのため、到達の公開の順序（F3・F6）、Replay の照合と世代の固定（F4・F8）、開始時の入力での駆動は、軌跡の再生では検出しません。故障の一覧のテストで検出します。

| 軌跡 | 内容 | Go | TypeScript | Python | Rust |
|---|---|---|---|---|---|
| `sdk-identity-completes.json` | 正の確認：承認・支払い・再起動の後、リプレイが終わった P の結果を使って完了する | 再生 | 再生 | 再生 | 再生（#220、保留中） |
| `sdk-identity-completes-legacy.json` | 正の確認：旧い形式の P の結果を、更新後のリプレイが使う | 部分（埋め込みの写し。契約は段階 4） | 部分（埋め込みの写し。契約は段階 4） | 部分（埋め込みの写し。契約は段階 4） | 部分（埋め込みの写し。契約は段階 4）（#220、保留中） |
| `sdk-identity-no-keep-start.json` | `KeepStart` を外した反例 | 再生 | 再生 | 再生 | 再生（#220、保留中） |
| `sdk-identity-no-check-resubmit.json` | `CheckResubmit` を外した反例 | 再生 | 再生 | 再生 | 再生（#220、保留中） |
| `sdk-identity-no-lossless.json` | `Lossless` を外した反例 | 再生 | 再生 | 再生 | 再生（#220、保留中） |
| `sdk-identity-no-version-only-joins.json` | `VersionOnlyJoins` を外した反例 | 再生 | 再生 | 再生 | 再生（#220、保留中） |
| `sdk-identity-no-refuse-leaves-run.json` | `RefuseLeavesRun` を外した反例 | 再生 | 再生 | 再生 | 再生（#220、保留中） |
| `sdk-identity-no-check-call.json` | `CheckCall` を外した反例 | 再生 | 再生 | 再生 | 再生（#220、保留中） |
| `sdk-identity-no-keep-digest.json` | `KeepDigest` を外した反例 | 部分（埋め込みの写し。契約は段階 4） | 部分（埋め込みの写し。契約は段階 4） | 部分（埋め込みの写し。契約は段階 4） | 部分（埋め込みの写し。契約は段階 4）（#220、保留中） |
| `sdk-identity-no-same-gen.json` | `SameGen` を外した反例 | 部分（埋め込みの写し。契約は段階 4） | 部分（埋め込みの写し。契約は段階 4） | 部分（埋め込みの写し。契約は段階 4） | 部分（埋め込みの写し。契約は段階 4）（#220、保留中） |
| `sdk-identity-no-same-gen-always.json` | `SameGenAlways` を外した反例 | 部分（埋め込みの写し。契約は段階 4） | 部分（埋め込みの写し。契約は段階 4） | 部分（埋め込みの写し。契約は段階 4） | 部分（埋め込みの写し。契約は段階 4）（#220、保留中） |
| `sdk-identity-no-same-gen-always-same-input.json` | 同上（開始時の入力だけ） | 部分（埋め込みの写し。契約は段階 4） | 部分（埋め込みの写し。契約は段階 4） | 部分（埋め込みの写し。契約は段階 4） | 部分（埋め込みの写し。契約は段階 4）（#220、保留中） |
| `sdk-identity-no-lost-is-unverifiable.json` | `LostIsUnverifiable` を外した反例 | 再生 | 再生 | 再生 | 再生（#220、保留中） |
| `sdk-identity-no-lost-is-unverifiable-own.json` | 同上（外からの実行なし） | 再生 | 再生 | 再生 | 再生（#220、保留中） |
| `sdk-identity-no-legacy-by-format.json` | `LegacyByFormat` を外した反例 | 再生 | 再生 | 再生 | 再生（#220、保留中） |
| `sdk-identity-no-legacy-exception.json` | `LegacyException` を外した反例 | 部分（埋め込みの写し。契約は段階 4） | 部分（埋め込みの写し。契約は段階 4） | 部分（埋め込みの写し。契約は段階 4） | 部分（埋め込みの写し。契約は段階 4）（#220、保留中） |
| `sdk-identity-no-stop-unverifiable.json` | `StopUnverifiable` を外した反例 | 再生 | 再生 | 再生 | 再生（#220、保留中） |
| `sdk-identity-no-stop-unverifiable-foreign.json` | 同上（再投入の整合性で判定） | 再生 | 再生 | 再生 | 再生（#220、保留中） |
| `sdk-identity-no-check-gen.json` | `CheckGen` を外した反例 | 再生 | 再生 | 再生 | 再生（#220、保留中） |
| `sdk-identity-no-check-return-gen.json` | `CheckReturnGen` を外した反例 | 再生 | 再生 | 再生 | 再生（#220、保留中） |
| `sdk-identity-no-check-return-gen-same-input.json` | 同上（開始時の入力だけ） | 再生 | 再生 | 再生 | 再生（#220、保留中） |

#### 故障の一覧と、検出するテスト

#216 のレビューで見つかった故障（F1〜F8）と、#225 の CI で見つかった故障（F9）です。どれも、修正を戻すと表のテストが落ちることを確かめています。TypeScript のテストは `sdk/ts/src/identity.test.ts`、Python は `sdk/python/tests/test_identity.py`、Rust は `sdk/rust/tests/identity.rs` にあります。

| | 故障 | 確かめること | Go | TypeScript | Python | Rust |
|---|---|---|---|---|---|---|
| F1 | 照合した世代と別の実行の結果を返す | 完了した実行に同じ入力で再投入して合流した直後、実行が消され、別のプロセスが同じ ID・別の入力で実行を完了する。最初の再投入は、別の実行の結果を返してはならない（Wait・Suspend） | kairotest `ResultIsOfTheRunChecked`、`TestCallWaitedForIsTheCallChecked`、軌跡 `no-check-return-gen`（2 本） | the result is of the run checked（wait・suspend）、result is never of another run | `test_result_is_of_the_run_checked`、`test_result_is_never_of_another_run` | `result_is_of_the_run_checked`（#220、保留中） |
| F2 | 拒否した再投入が旧形式の親子を変える | 世代のない親と子で、Parent を付けた違う入力の再投入を拒む。親にも子にも何も書かない（世代の採用を含む） | `TestRefusedAttachedChildChangesNoGeneration`、storetest `TestSQLiteRefusalsOfAnOldChildChangeNothing` | a refusal of an old child changes nothing | `test_refused_attached_child_changes_no_generation` | `refusals_of_an_old_child_change_nothing`（別の入力）（#220、保留中） |
| F3 | 照合の前に復旧を許可する | **期待：** 照合の直前で止めた時点で、呼び出しの復旧は許されない（`mayAdvance` 相当が false。ほかの駆動の照合がすでにコミットしていれば true でよい）。照合を拒んだトランザクションの中（コミットや巻き戻しの前）でも、到達の印は立たない。拒んだ後も false のまま。照合に成功したか作った呼び出しは、手順が動いている間 true | `TestReachIsPublishedOnceChecked` | a reach is published once checked | `test_reach_is_published_once_checked` | `reach_is_published_once_checked`（#220、保留中） |
| F4 | 読み取り専用の評価が違う入力の結果を使う | 記録 9007199254740992 に 9007199254740993 で到達しても、記録の結果を使わずに照合で止まる | `TestReplayChecksTheRecords` | Replay checks the records it reaches | `test_replay_checks_the_records` | `replay_checks_the_records`（#220、保留中） |
| F5 | 同じ入力を何度も JSON にする | 呼ぶたびに値が変わる JSON 化でも、呼び出しの ID・保存した入力・ダイジェスト・ハンドラーの値が、1 回目の JSON テキストに揃う | `TestInputIsMadeJSONOnce` | an input is made JSON once | `test_input_is_made_json_once` | `input_is_made_json_once`（#220、保留中） |
| F6 | 未確定のトランザクションで到達を公開する | **期待：** 作成のトランザクションが確定する前（別の処理が同じ ID の行を先に作り、作成側が巻き戻る前）に、`mayAdvance` 相当は false。作成側は、その後の照合で不一致になる。到達の印は、コミットが成功した後、手順を実行に移す前に立つ | `TestReachIsPublishedAfterCommit` | a reach is published after the commit | `test_reach_is_published_after_commit` | `reach_is_published_after_commit`（#220、保留中） |
| F7 | 違う親での拒否が旧形式の子を変える | 世代のない子 c が親 p に属するとき、同じ依頼で Parent(q) を付けた再投入、および親が終わった場合を拒み、子に世代を与えない | `TestRefusalsOfAnOldChildChangeNothing`、storetest `TestSQLiteRefusalsOfAnOldChildChangeNothing` | a refusal of an old child（another parent・its parent finished） | `test_refusals_of_an_old_child_change_nothing` | `refusals_of_an_old_child_change_nothing`（別の親・親が終わった）（#220、保留中） |
| F8 | 読み取り専用の評価が違う世代の記録を組み合わせる | 根を読んだ後に実行が消され、同じ ID・同じ入力で作り直されても、作り直した側の結果を使わない | `TestReplayIsOfTheRunItRead` | Replay is of the run it read | `test_replay_is_of_the_run_it_read` | `replay_is_of_the_run_it_read`（#220、保留中） |
| F9 | 読み取り専用の評価の診断が、並列の読み出しの答えの順で欠ける | 並列に呼んだ 2 つの呼び出しのうち、記録のある方の読み出しを、評価が記録のない方で止まるまで止めておく。結果には両方の呼び出しが載る（ID か入力ごとに比べ、ソートしない） | `TestReplayGivesTheCallsOfABranchAnsweredLate`、`TestReplayGivesTheCallsOfABranchThatStartedLate`・`TestReplayGivesTheCallsOfEveryBranchOfAWideParallel`（`Parallel` の枝が遅れて始まる場合） | Replay gives the calls reached in parallel（評価の後も続く枝が、作用を起こさず、何も書かないことを含む） | `test_replay_gives_the_calls_reached_in_parallel` | `replay_gives_the_calls_of_a_branch_that_started_late`・`replay_gives_the_calls_of_every_branch_of_a_wide_parallel`（`parallel` の枝が遅れて始まる場合） |

### kairod に接続した形の、止まった駆動の返し方（ADR 0101 の追記）

止まった駆動（ADR 0084 の逸脱、ADR 0099 の照合の拒否、ADR 0101 の知らない版、呼び出しの結果の消失）は、kairod に `retry=false` で返し、次の出来事まで取得の対象にしません。保存先の一時的な誤りと、利用者が明示した再試行は、`retry=true` のままです。

- **確かめること：** 実際の kairod に接続して、時間でなく回数で確かめます。
  - 止まった実行だけでも `tick` が終わる。その `tick` の中で、その実行の取得は 1 回、`run.stuck` も 1 回である。
  - 同じ `tick` で、ほかの実行は完了する。
  - 止まった実行は失敗にならず、作用は再実行されない。
  - 明示した再試行は、再び取得されて完了する。
  - 出来事（同じ ID の `Run` など）が来ると、取得は 1 回だけ増える。取り消すと、cancelled で終わる。
- **空回りしたときの落ち方：** 同じ実行の取得が 10 回を超えたら、理由を付けて落とします。修正を戻すと、この形で落ちることを確かめています。
- **照合の拒否：** kairod は依頼を照合しないので、kairod に接続した形では起きません。分類は、Go の単体テストで確かめます。
- **待機モード：** 常駐の取得ループを持つのは Go だけです。TypeScript と Python は、ID を指定した駆動だけを確かめます。

| | Go | TypeScript | Python | Rust |
|---|---|---|---|---|
| テスト | `TestKairodStuckRunsDoNotSpinTick`、`TestKairodStuckRunsDoNotSpinWaitMode`、`TestStuckDriveIsNotRetried` | `sdk/ts/src/kairod-spin.test.ts` | `tests/test_workflow.py` の `test_stopped_drives_are_not_claimed_again_in_the_tick_over_kairod`、`test_explicit_workflow_retry_is_claimed_again_over_kairod`、`test_stopped_drive_is_not_ready_again_in_wait_mode_over_kairod` | 対象外（kairod に接続する形を持たない） |

## 呼び出しの ID の規則の判定（ADR 0100・0101）

`tla/SdkCallRule.tla` は、版のない実行（ADR 0100 より前に始まった実行）を、どの呼び出しの ID の規則で駆動するかの判定規則を検査するモデルです。実装より先に、判定規則そのものを確かめるために置いています。

- **状態：** ワークフロー W が、`Date` の呼び出し d と、同じ日付の ISO 文字列の呼び出し s を並列に呼びます。2 つの保存された入力は同じテキストで、ダイジェストでは区別できません。旧い TypeScript の規則では d の ID の正規形が `{}`、JSON の規則では ISO 文字列になります。
- **環境：** 次のものを、すべての組み合わせで調べます。
  - 開始した系統（TypeScript か、Go・Python）
  - 並列の 2 つの呼び出しが番号を得る順序
  - 更新の前に記録された呼び出しの部分集合（途中で止まった場合を含む）
  - 更新の後に駆動する SDK の系統
- **事実と不変条件：** 次の 2 つを不変条件にします。
  - `NotConfused`：呼び出しは、自分の確定した結果だけを取る。
  - `OnceEach`：呼び出しの作用は、高々 1 回である。

| 設定 | 判定規則 | 結果 |
|---|---|---|
| `SdkCallRule.cfg` | 開始の記録を書いた系統で決める（ADR 0100 の決定項 3） | 112 状態で成り立つ |
| `SdkCallRuleFinishes.cfg` | 同上 | 正の確認：拒まずに最後まで進む軌跡がある |
| `SdkCallRulePromote.cfg` | 記録された呼び出しがすべて新しい規則と矛盾しなければ、版 1 として扱う（最初の提案） | 反例：TypeScript で始まり、d が先に番号を得る並列の呼び出しで、s だけが旧い規則の ID で記録された実行。s の記録は新しい規則と矛盾しないので版 1 と判定され、s を作り直す（作用の重複）か、d が s の結果を取る |
| `SdkCallRuleOwn.cfg` | 判定せず、駆動する SDK の旧い規則で続ける | 反例：TypeScript で始まった実行を Go が引き継ぎ、記録された d に別の ID で到達して作り直す |
| `SdkCallRuleOwnSameFamily.cfg` | 駆動する SDK のこれまでの規則で続ける。駆動するのは、実行を始めた SDK と同じ規則の SDK（ADR 0101） | 64 状態で成り立つ |
| `SdkCallRuleAllJSON.cfg` | 版のない実行も、すべて JSON の規則で続ける（TypeScript だけの運用） | 反例：旧い規則で記録された d に、別の ID で到達して作り直す（作用の重複） |
| `SdkCallRuleMixed.cfg` | 開始の記録の系統で決める。ただし、更新の前に別の系統の SDK が呼び出しを作っていた場合を含める | 反例。呼び出しの記録からは作った系統が分からないので、どの判定規則でも防げない。ADR 0100 の保証の範囲の外 |

```sh
cd scripts/qualification/tla
java -cp tla2tools.jar tlc2.TLC -deadlock -workers 1 -config SdkCallRule.cfg SdkCallRule.tla
```

## 子の ID の投入が子に届く条件を、kairod のエンジンで確かめる（ADR 0103）

`tla/SdkResubmitReach.tla` の軌跡を、kairod のエンジン（`engine/`）で再生します。ADR 0103 が採った規則（構成 Draft65）どおりに、エンジンが投入を照合し、子を作り、子に届かせるかを確かめます。

```sh
scripts/qualification/tlc-sdk-resubmit-reach.sh   # 検査し、12 本の軌跡を sdk/testdata/models/resubmit/ に書く
go test -race -tags qualification ./engine -run '^TestResubmitReachQualificationModel$' -v
```

- **軌跡：** 先頭の `init` は、モデルが選んだ初期状態です（W の駆動、C の有無と状態）。ほかのモデルと違って捨てずに残し、再生の側で作ります。
  - 採った規則の正の確認（6 本）：`Draft65` の `NotWokenAndCompleted`・`NotReachedAndCompleted`・`NotExternalReachedAndCompleted`・`NotOmittedReachedExternal`、更新の構成の `Draft65Old` の `NotOldReachedAndCompleted` と `Draft65Legacy` の `NotReachedAndCompleted`。エンジンで最後まで進み、名前の挙動が起きることを確かめます。
  - 退けた規則の反例（6 本）：`Today`・`Id` の `ChildGoesOnOnlyWhenReached65` と `ChildMadeUnderItsParent`、`NoOrigin` の `ChildGoesOnOnlyWhenReached65`、`Draft65LegacyGap`（Legacy "id"）の `ChildGoesOnOnlyWhenReached65`。`NoOrigin` は子を作るときに世代を確かめるので、`ChildMadeUnderItsParent` の反例はありません（スクリプトで成り立つことを確かめます）。
- **写し方：** W と C はどちらも `kairo.workflow` の実行です。外からの印（`external_parent`）を持てるのはワークフローの開始の記録だけだからです。投入は `Submit`、駆動の取得と返却は `ClaimWorkflow`・`ReleaseWorkflow`、`call-done` は C の `FinishWorkflow`、`restart` はエンジンを閉じて開き直すことに当てます。`remove` は、時計を `IdempotencyTTL` より進め、ほかの実行を 2 つ終わらせて、W と C を最近の実行から外します（`Config.RecentRuns` は 2）。古い世代の駆動は、前の世代の Generation を ParentGen に持つ投入です。
- **参照：** モデルの規則を Go で書き直したもの（`rsModel`）を、テストの中にだけ置きます。各段で、エンジンから読んだ状態と、エンジンの答えから記録した事実（判定、見つけた世代、作った子とその親の実行、子に届いたか、W を起こしたか、返した結果）が、参照と一致することを確かめます。そのうえで、構成の不変条件を、エンジンの事実の上で確かめます。
- **結果の照合：** W と C は、世代ごとに別の結果で終わります（C の k 世代は `{"c":k}`、W の g 世代は取った C の結果を含む `{"took":…,"w":g}`）。どの実行も KeepOutput で出力を保持し、再起動の後や、最近の実行から外れた後にも読めるようにします。各段の W と C の結果、`return` で受け取った結果、`after` で W が取った C の結果を、参照の期待値と照合します。
- **ファイル：** `engine/resubmit_reference_test.go`（参照と不変条件）、`engine/resubmit_engine_test.go`（モデルの操作とエンジンの対応・観測）、`engine/resubmit_model_test.go`（軌跡の再生と種）。
- **検証の範囲（結果の返却）：** この再生が確かめるのは、エンジンの側です。各世代の結果を、その世代の実行の記録として保持し、照合した世代とともに答えることです。
  - 結果を返すとき（`return`）、受け取った世代と今の世代の比較は、テスト自身がします（`engine/resubmit_engine_test.go` の `return`）。投入が答えた世代を、SDK が結果の取得・待機・返却まで持ち続け、別の世代の結果を `ResultLostError` にすることは、この再生では確かめません。
  - SDK の側は、各 SDK の kairod のテストで確かめます。
    - Go：`sdk/go/kairod_resubmit_test.go` の `TestKairodRunResultIsOfTheRunChecked`、`TestKairodRunDrivesOnlyTheRunChecked`、`TestKairodCallResultIsOfTheRunChecked`
    - TypeScript：`sdk/ts/src/workflow.test.ts` の `kairod results of the run checked`
    - Python：`sdk/python/tests/test_workflow.py` の `test_another_run_of_the_id_where_the_result_is_read_is_the_result_lost`、`test_a_later_run_of_the_id_given_to_drive_is_not_driven_for_it`、`test_another_run_of_a_calls_id_is_the_calls_result_lost`
- **反例の扱い：** まず参照を軌跡の規則のまま流し、すべての段が進み、最後の段で不変条件が破れることを確かめます（Go の参照が TLA と同じであることの確認）。次にエンジンを採った規則で流し、答えが分かれる段を表と照らし合わせます。最後の段まで進んでも、エンジンの事実の上では不変条件が成り立つことを確かめます。
- **種：** 固定の種（既定 30、`KAIRO_MODEL_SEEDS`）で、モデルの操作を無作為に選び、モデルが許すものだけを当てます。W の投入の照合と変更の間に、W の実行の取り消し・削除・作り直しを挟む操作（`across`、`testBeforeResume`）も選びます。変更されるのは照合した世代だけで、そうでなければ照合し直すこと（resume）を確かめます。
- **モデルとの違い：** エンジンは、依頼より先に親を確かめます。モデルでは依頼が先です。どちらでも拒み、何も変えず、判定はどちらも正しいので、参照はエンジンの順に合わせます。
- **当てない操作：** `nogen`（Genless "refuse"）は採っていないので当てません。親の実行だけが終わって子が残る状態は、モデルにありません（取り消しは木全体を終わらせます）。このため、startRun と laneStart の `parentGenRefused` を外しても、この再生では見つかりません。外すと `TestChildOutlivingItsParentRunIsNotTakenByTheNextRun` が落ちます。

## ドメインの共通定義（`KairoDomain.tla`）

`tla/KairoDomain.tla` は、ドメインの共通定義です（`docs/verification-model.ja.md` の 2・3 節）。状態も規則も持たず、事実の語彙と、事実の上で判定する性質だけを定義します。検証のモデル（段階 1 の `RunTree`、段階 2 の `SdkResult`）は、自分の状態から事実を作り、この定義で判定します。

| 定義 | 内容 |
|---|---|
| `Run`、`ChildOf`、`Children` | 実行（ID と世代）と、親子の所属。子の記録にある親と親の世代で決める。親の世代を記録していない子は、親の ID の今の実行の子とする（推測しない、ADR 0103） |
| `Identity` | 実行の同一性：操作が変えた実行は、その操作が対象とした実行だけ |
| `Consistent` | 親子関係の整合性：生きている親の実行が見る子と、完了が待つ未完了の子が、子の記録から求めた集合と一致する |
| `NoEffect` | 拒否の無作用性：拒否された操作を履歴から除いた影の状態と、観測できる状態が一致する |
| `Justified` | 応答の正当性：成功・拒否・誤りのどの応答も、そのときの真実が許す応答である（依頼が違うのに成功として受け付けた投入は、正当でない） |
| `Reused` | 確定結果の再利用：自分の実行の終わった呼び出しに同じ依頼で到達したら、保持された確定結果そのもの（ほかの結果ではない）を使い、作用を再び起こさない |
| `Local` | 後片付けの局所性：失効した実行の後片付けは、ほかの実行を変えない |
| `Stable` | 同じ記録に対する、同じ照合の条件（依頼、名乗った親とその世代）での判定は、再起動の前後で変わらない。条件が違えば、判定が違うのは正当 |
| `Settled` | 進行性の判定：終わったか、正当な待ち（シグナル・承認・要確認・止まった）にある |

`tla/KairoDomainCheck.tla` は、この定義そのものの検査です。各性質が、守る履歴では成り立ち、`docs/verification-model.ja.md` の 10 節の故障の形で破る履歴では成り立たないことを、`ASSUME` で確かめます。緩すぎて破れない定義や、厳しすぎて成り立たない定義を、モデルが使う前に見つけます。各定義を常に真・常に偽に置き換えると、どれも検査が落ちることを確かめています。`sdk-models.sh` が、ほかのモデルの前に検査します。

```sh
scripts/qualification/tlc-trace.sh holds KairoDomainCheck KairoDomainCheck
```

## kairod の木（`RunTree.tla`、検証設計の段階 1）

`tla/RunTree.tla` は、kairod の木の検証モデルです（`docs/verification-model.ja.md` の段階 1）。親のワークフロー P と、その子であるか、子でない実行である c のまわりの、kairod が持つもの（P の子の索引、終わった実行のマーカー（失効し、後で掃除される）、P の駆動、止まりうるレーン、2 つのシャードの復元の順序）を表します。真実（何を、どの依頼で、親のどの実行の下で始めたか）は、実装の状態とは別の変数に持ち、`KairoDomain` の性質で判定します。

- **規則：** kairod の今の規則を定数にしています。ADR 0103 のレビューで見つかった 12 件（不具合 1〜5、7〜11、13、15）と、3 の復元の側（3'：復元のときだけグラフの実行の印を失う、`RecoverKind`）は、それぞれ 1 つの定数を FALSE にすると戻ります。
- **再起動の前後の判定（`Judges`）：** 同じ記録を、同じ依頼で、再起動の前と後に判定する操作（`judge`）を入れた、小さな構成です。主の構成では、判定は高々 1 件しか起きず、判定の安定（`VerdictsStable`）が働かないため、分けて検査します。
- **操作：** 投入は「終わった実行を探す → （`testBeforeAttach` で止められる）→ 親に付けて開始する」の 2 手に分けます。止められるのは、実装に中断点があるところだけです。
- **進行性：** 保留した投入が再開され、c の作業が返り、P の完了が試し直されるという公平性のもとで、P の実行はいずれ終わるか、正当な待ち（c のレーンが止まった）に入ります（`Progress`）。

```sh
scripts/qualification/tlc-runtree.sh                 # 検査し、16 本の軌跡を sdk/testdata/models/runtree/ に書く
go test -race -run '^TestRunTreeModel$' ./engine     # 軌跡と 300 の種の再生（通常のテストに含まれる）
scripts/qualification/runtree-mutations.sh           # 11 件の故障と ADR 0105 の 2 規則をエンジンに戻し、検出を確かめる
scripts/qualification/mutations.sh engine-tests      # 故障 9・10 を、エンジンの個別テストで確かめる（ADR 0105 の後）
KAIRO_MODEL_TRACES=0 KAIRO_MODEL_SEEDS=3000 scripts/qualification/runtree-mutations.sh   # 無作為な列だけの検出力
```

- **軌跡：** 規則がすべて今の状態では、安全性と進行性が成り立ちます（主の構成 1,401,322 状態、`Judges` の構成 26,730 状態）。11 件の故障と ADR 0105 の 2 規則は、それぞれ検出する性質の反例を出し、3 つの証拠（親の次の実行での作り直し、再起動の時点で動いていた親の、再起動の後の完了、再起動の前後の同じ判定）とあわせて 16 本の軌跡にします。故障 9・10 は、ADR 0105 の後、エンジンの個別テストで確かめます（`docs/verification-model.ja.md` の「ADR 0105 による検証の層の変更」）。
- **ADR 0105：** 親の実行が保持の期間より古くなったら（`elapse` のときに動いていた親）、その駆動は渡さず（`ClaimsByAge`、性質 `DriveWithheld`）、新しい子を作らない（`CallsByAge`、許される答えは「再開の期限切れ」）。保持の期間は 1 つで固定し、すべての実行がマーカーを残す前提です。
- **再生（`engine/runtree_model_test.go`）：** テストは、送った操作から真実を自分で持ち、エンジンの答え・`Children`・`FinishWorkflow`・`DriveCandidates` だけを観測します。投入の答えの正当性（許される答えは真実から求める）、P の子の一覧、P の駆動（拒否された操作を除いた影と一致するか）、後片付けの局所性、再起動の前後の判定の安定を判定し、最後に進行性（保留を再開し、P の完了を試し、子を終わらせて試し直す）を判定します。
- **無作為な列：** 操作の種類を種ごとに半分ずつ選び（スウォーム）、有効な操作の種類から無作為に選びます。
- **変異（`mutations/runtree/*.patch`）：** 11 件の故障と ADR 0105 の 2 規則を、エンジンへのパッチとして持ちます（故障 9・10 は `mutations/engine-tests/`）。`go test -overlay` で当てるので、作業ツリーは変わりません。

## SDK が返す結果（`SdkResult.tla`、検証設計の段階 2）

`tla/SdkResult.tla` は、kairod に接続した SDK が返すものの検証モデルです（`docs/verification-model.ja.md` の段階 2）。同じ ID の W を投入する 2 つの投入者（`run` の場面）と、子 C を呼び、合図 `go` を待って C の結果を返す親 P（`child` の場面）を表します。kairod の答えは、届く前に保留できます。その間に、保持の期限（`elapse`）、同じ ID の別の実行（`other`・`raw`）、別のプロセスの駆動（`drive`）が起きます。P が C を初めて呼ぶ前から、他人が C の ID で実行を作っていることもあります（`squat`）。その ID は、同じ SDK の別のドライバーで、別の kairod に親を `probe` の ID で動かして知ります（SDK ごとの ID の規則を実行器に持たない）。

- **規則：** SDK の今の規則を定数にしています。不具合 6（`SubmitGenKept`）・12（`ChildGenKept`）・14（`FinishedChildTaken`）は、それぞれ 1 つの定数を FALSE にすると戻ります。
- **性質：** 返す結果の同一性（答えた世代の実行のものだけ）、答えの正当性（失った理由、拒否の理由を含めて、真実が許すものだけ）、確定した結果の再利用（再生は、終わった子の保持した結果を、関数を動かさずに得る）、進行性（親は終わるか、結果の消失・拒否で止まって `running` のまま残る）です。
- **共通の実行器（`internal/conformance`）：** 軌跡と無作為な列を、SDK ごとのドライバー（`Driver`）で流します。kairod（エンジン・HTTP の API・ワーカーのソケット）を同じプロセスで動かし、時計を進め、HTTP の答えを保留できる中継を前に置きます。真実は、送った操作から実行器が持ちます。観測するのは、SDK が返したもの（値、誤りの種類と理由、結果を失った呼び出しの ID、止まったか）、関数が動いた回数、親の保存状態（kairod の API から直接読む）です。ドライバーは何も判断しません。
- **Go のドライバー：** `sdk/go/conformance_test.go`（`TestConformanceSdkResult`、通常のテストに含まれる。軌跡と 100 の種）。

```sh
scripts/qualification/tlc-sdk-result.sh                        # 検査し、13 本の軌跡を sdk/testdata/models/sdkresult/ に書く
go test -race -run '^TestConformanceSdkResult$' ./sdk/go        # 軌跡と 100 の種の再生
scripts/qualification/mutations.sh sdkresult-go                # 6 件の故障と ADR 0105 の 4 件を戻し、検出を確かめる
KAIRO_MODEL_TRACES=0 scripts/qualification/mutations.sh sdkresult-go   # 無作為な列だけの検出力
```

- **変異（`mutations/sdkresult-go/*.patch`）：** 不具合 6・12・14 と、段階 2 で見つかった 16〜18 です。`mutations.sh` は、変異を当てない状態でテストが通ることを先に確かめます。当たらないパッチは、逆向きに当てずに止まります。検出に数えるのは、性質の違反で落ちたサブテスト（実行器が `violated: <サブテスト>` と報告したもの）だけです。準備や待ちの失敗で落ちたサブテストがあれば、その回は測定にならないので止まります。`runtree-mutations.sh` は `mutations.sh runtree` と同じです。

## 3 つの SDK に共通の検証（`sdk-models.sh`）

```sh
scripts/qualification/sdk-models.sh            # TLC と、すべての SDK の再生
scripts/qualification/sdk-models.sh go ts      # 一部の SDK だけ
KAIRO_SDK_PG_DSN=... KAIRO_SDK_PG_MODULE=... KAIRO_PYTHON=... scripts/qualification/sdk-models.sh
```

- **TLC：** 各モデル（`SdkRecovery`、`SdkGeneration`、`SdkRunIdentity`、`SdkResubmitReach`）を 1 回だけ検査し、軌跡を一時的な場所に書きます。検証は、リポジトリの中を何も書き換えません。
- **軌跡の照合：** 一時的な場所の軌跡と、`sdk/testdata/models/` に置いた軌跡が違えば失敗します。
- **軌跡の書き直し：** 検証とは別の操作です。モデルを変えたら、`tlc-sdk-recovery.sh`・`tlc-sdk-generation.sh`・`tlc-sdk-identity.sh`・`tlc-sdk-resubmit-reach.sh` を引数なしで流して `sdk/testdata/models/` に書き直し、コミットします。
- **再生が実行されなければ失敗：** 名前を挙げた（または既定のすべての）SDK が、再生を 1 つも実行しなければ失敗します。テストがすべて飛ばされた場合も、対象のテストが 0 件だった場合も同じです。`KAIRO_SDK_PG_DSN` を付けたときは、TypeScript と Python の PostgreSQL での再生も実行されなければ失敗します。
- **各 SDK の再生：** 各 SDK が、自分の受け持つモデルの軌跡を再生します。
  - Go は、復旧・世代・実行の同一性の 3 つのモデルを受け持ちます。
  - TypeScript は、世代と実行の同一性のモデルを受け持ちます。実行の同一性の再生は SQLite だけで、`KAIRO_SDK_PG_DSN` を付けても PostgreSQL での再生は求めません（`models_ts_pg`）。
  - Python は、世代と実行の同一性の 2 つのモデルを受け持ちます。
  - Rust は、復旧・世代・実行の同一性の 3 つのモデルを受け持ちます。
  - kairod（`run_kairod`）は、子の ID の投入が子に届く条件のモデル（`resubmit`、ADR 0103）を、エンジンの上で再生します。SDK ではありませんが、同じ形で足しています。
- **SDK の足し方：** `run_<sdk>` の関数と、受け持つモデルの一覧を 1 つずつ足すだけです。Rust の SDK（ADR 0098）は、この形で足しました（`run_rust`。復旧・世代・実行の同一性の 3 つのモデルを受け持ちます）。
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
