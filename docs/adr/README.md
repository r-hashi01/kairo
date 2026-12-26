# ADR（Architecture Decision Records）

設計判断を1判断1ファイルで記録します。運用のルールは [0000](0000-record-decisions.md)、今後の執筆・レビュー規約は [authoring-guideline.md](authoring-guideline.md)、書式は [template.md](template.md) にあります。判断を変えるときは既存のファイルを書き換えず、新しい ADR で置き換えます。

| # | 決定 | 状態 |
|---|---|---|
| [0000](0000-record-decisions.md) | 設計判断を ADR として記録する | 承認（0017 で補足） |
| [0001](0001-pure-transition-core.md) | 状態遷移は I/O のない純粋関数とし、時刻はイベントで渡す | 承認 |
| [0002](0002-shard-per-core-event-loop.md) | 1コア1シャードのイベントループが実行を所有し、ロックを持たない | 承認 |
| [0003](0003-typed-effects-undeclared-is-real.md) | 作用に型を付け、宣言のないものは「実」として扱う | 承認 |
| [0004](0004-output-commit-for-real-commands.md) | 状態は先に適用し、外に出る作用だけを耐久化まで保留する（出力コミット） | 承認 |
| [0005](0005-per-shard-append-only-log.md) | 耐久性ログはシャード×ティアごとの追記ログとし、group commit する | 承認（一部を 0016 で置き換え） |
| [0006](0006-ir-serialization-json.md) | IR の直列化は JSON とし、計画はノード仕様と組にして凍結する | 承認 |
| [0007](0007-no-replication-in-v0.md) | 複製は v0 に含めず、Sink の差し替えで後から足せるようにする | 承認 |
| [0008](0008-blob-threshold-and-typed-fields.md) | 16 KiB を超える出力はブロブにし、型付きフィールドは状態に残す | 承認 |
| [0009](0009-worker-protocol-framed-json.md) | ワーカープロトコルは長さ付きフレーム＋JSON で、pull とクレジット制にする | 承認 |
| [0010](0010-hierarchical-timing-wheel.md) | タイマーは階層タイミングホイールで持ち、OS タイマーは1本だけ | 承認 |
| [0011](0011-snapshot-eviction.md) | 待つだけの実行はスナップショットにしてメモリから外す（耐久化済み LSN まで） | 承認 |
| [0012](0012-scheduler-single-owner.md) | スケジューラはトークンバケットとテナント間ラウンドロビンで、単一 goroutine が所有する | 承認 |
| [0013](0013-branch-only-on-typed-fields.md) | 条件分岐は bool / int / number / enum の型付きフィールドに限る | 承認 |
| [0014](0014-stdlib-only.md) | ランタイムは標準ライブラリだけで作る | 承認 |
| [0015](0015-shape-values-with-protected-steps.md) | 値の整形は保護ステップ（pass / append）で行い、IR の構成要素を増やさない | 承認 |
| [0016](0016-log-compaction.md) | ログはチェックポイントとセグメント単位の退役で圧縮する | 承認（リカバリの一部を 0090 で置き換え） |
| [0017](0017-approve-adr-before-implementation.md) | ADR は実装に入る前に承認を得る | 承認 |
| [0018](0018-optional-sqlite-backend.md) | 保存先の既定はファイル形式とし、SQLite は別モジュールの任意の実装として試す | 承認 |
| [0019](0019-no-atomic-storage-interface.md) | 保存先インターフェースは変えない（SQLite の第 2 段階は行わない） | 承認 |
| [0020](0020-pluggable-sql-backends.md) | 指定があれば SQL データベース（PostgreSQL、MySQL、TiDB、Oracle、SQLite）に保存できるようにする | 承認 |
| [0021](0021-encrypt-and-authenticate-stored-data.md) | 保存するログとスナップショットを、任意で暗号化し改ざんを検知する | 承認 |
| [0022](0022-blob-dir-hashed-names.md) | blob.Dir は、オブジェクト名をハッシュしたファイル名で保存する | 承認 |
| [0023](0023-durable-idempotent-submit.md) | Submit は開始が耐久化してから返し、RunID を冪等キーとして扱う | 承認 |
| [0024](0024-per-run-blob-collection.md) | ブロブは実行ごとにまとめて保存し、実行の終了時に消す | 承認（SQL 側は 0025 で置き換え） |
| [0025](0025-binary-collation-and-prefix-group-delete.md) | 名前は大文字小文字を区別してバイト順で比較し、MySQL / TiDB には VARBINARY で手当てする | 承認 |
| [0026](0026-cancel-running-tasks.md) | 中断した手順は、実行中のタスクにも取り消しを届ける | 承認 |
| [0027](0027-durable-finished-markers.md) | 終わった実行の記録を期限つきで永続化し、再起動をまたいで冪等にする | 承認 |
| [0028](0028-dify-workflow-backend.md) | Dify のワークフロー実行を置き換えられるエンジンにする（ノードは Python ワーカーで動かす） | 承認 |
| [0029](0029-graph-execution-model.md) | 任意のグラフ（DAG）を実行の基本形にする（木の構成要素はグラフに変換する） | 承認 |
| [0030](0030-error-strategies-and-run-limits.md) | ノードごとのエラー処理（retry / fail-branch / default-value）と、実行の上限を持つ | 承認 |
| [0031](0031-dify-conditions-and-node-handles.md) | Dify の条件は組み込みの保護ステップで評価し、分岐のハンドルはノードの設置ごとに宣言できるようにする | 承認 |
| [0032](0032-iteration-and-loop-semantics.md) | map と loop を、Dify の iteration と loop の意味論で動かせるようにする | 承認 |
| [0033](0033-variables-and-assignment.md) | 書き換えられる変数（loop 変数と会話変数）を持ち、代入は組み込みの保護ステップで行う | 承認 |
| [0034](0034-execution-event-feed.md) | 欠落しない実行イベントの出口を、ログから決定的に導いて作る | 承認 |
| [0035](0035-dify-node-effects-and-unknown-outcomes.md) | Dify のノードに作用の型を割り当て、結果が不明な実の命令は、明示した設置に限って「失敗」として扱えるようにする | 承認 |
| [0036](0036-dify-adapter-synthesizes-graphon-events.md) | Dify 側のアダプタは、kairo のトレースから graphon のイベントを合成し、Dify の既存の下流をそのまま使う | 承認 |
| [0037](0037-dify-integration-plan.md) | Dify との統合は、WorkflowEntry の差し替えと、Dify 専用の kairo デーモンで行う | 承認 |
| [0038](0038-dify-without-celery.md) | Dify のワークフローの実行から Celery をなくし、仕事の配布は kairo が担う。枠の単位は実行ではなくノードの実行にする | 承認 |
| [0039](0039-concurrency-from-constraints.md) | 同時実行数は固定値で決めず、外部の制約、手元の資源、下流の容量から決める | 承認 |
| [0040](0040-downstream-that-cannot-finish.md) | Dify の記録を書けない実行は、やり直したうえで失敗として記録し、ack する | 承認 |
| [0041](0041-per-run-cost.md) | 実行 1 回あたりのコストは、その実行に要る仕事だけにする | 承認 |
| [0042](0042-n8n-integration-plan.md) | n8n との統合は、n8n の engine v2 の「データプレーン」を kairo で置き換える形で行う | 承認 |
| [0043](0043-output-ports-and-batches.md) | 出力の口が複数あるステップと、切り出しながら回すループを IR に足す | 承認 |
| [0044](0044-run-end-notice-to-workers.md) | 実行の終わりを、希望したワーカーに知らせる | 承認 |
| [0045](0045-step-result-that-waits.md) | ステップの結果として「期限まで待ってから、この出力で終わる」を返せるようにする | 承認 |
| [0046](0046-run-affinity-for-workers.md) | 実行ごとの状態を持つワーカーには、同じ実行の仕事をなるべく同じ接続に渡す | 承認 |
| [0047](0047-n8n-node-effects-by-type.md) | 外に作用しない n8n のノードは、「実」でなく「非保護」のステップにする | 承認 |
| [0048](0048-distribution-as-bundled-binary.md) | kairo は、kairod のバイナリを同梱した言語ごとのパッケージとして配る | 0051 により置き換え |
| [0049](0049-sdk-graph-and-code-apis.md) | SDK は、グラフの API と、コードで書くワークフローの API の 2 段で用意する | 承認 |
| [0050](0050-keep-outputs-of-finished-runs.md) | kairod では、指定した実行は、終わった後も出力を冪等の期間のあいだ残す | 承認 |
| [0051](0051-no-resident-runtime.md) | kairo は常駐するサーバーを前提にしない: コアを利用者のプロセスに埋め込み、DB だけを使う | 承認（一部を 0079 で置き換え） |
| [0052](0052-http-actions.md) | アクションを HTTP(S) で呼べるようにする（結果はその場か、後からコールバックで受ける） | 承認 |
| [0053](0053-scheduler-entry-points.md) | サーバーレスのランタイムを、スケジューラーの定期実行か、次の時刻を知らせる一度きりの予約で起こす | 承認 |
| [0054](0054-remove-finished-runs-embedded.md) | 埋め込みのランタイムは、終わった実行を、それを含む実行ごとまとめて、冪等の期間の後に消す | 承認 |
| [0055](0055-jev-typed-decisions.md) | 型付きの判断（TypeSafe Jev）を、別モジュールのアクションとして、kairod と埋め込みの両方から使えるようにする | 承認 |
| [0056](0056-time-budgets-are-measured-not-tested.md) | 時間の予算は、テストでも CI でも判定しない: 決まったマシンで測り、変更の前後で比べる | 承認 |
| [0057](0057-distribution-and-releases.md) | 配布の形: SDK は kairo-sdk として npm と PyPI に、kairo.wasm を同梱し、タグからの 1 本のリリースで出す | 承認 |
| [0058](0058-go-sdk.md) | Go の SDK を用意する: コアを WASM なしで埋め込み、TypeScript・Python と同じ表と同じ取り決めで動かす | 承認。追記の一部は 0102 により置き換え |
| [0059](0059-embedded-runtime-gaps.md) | 埋め込みのランタイムの不足を埋める: 動かす側の借用で再開し、先に来たシグナルを受け、上限・待ちの期限・一覧・投げっぱなしの開始を足す | 承認（一部を 0078 で置き換え） |
| [0060](0060-code-changes-under-running-workflows.md) | 実行中のワークフローの下でコードと設定が変わるとき: ワークフローは版で固定し、呼び出しは今の設定で続ける（作用は弱めない） | 承認。一部は 0102 により置き換え |
| [0061](0061-first-recorded-workflow-settlement-wins.md) | コードで書くワークフローの完了と取り消しは、先に記録された結果だけを返す | 承認 |
| [0062](0062-children-run-only-when-replay-reaches-them.md) | 子の実行は親のリプレイが到達したときだけ再開し、親が終わる前に未完了の子孫を取り消す | 承認 |
| [0063](0063-retry-workflow-after-transient-store-errors.md) | 一時的な保存先エラーではワークフローを失敗にせず、駆動を譲ってリプレイする | 承認 |
| [0064](0064-atomic-signal-receipts-and-only-if-waiting.md) | Signal の適用を原子的に確認し、待ちの番号と先取りかどうかを返す | 承認 |
| [0065](0065-attach-external-workflow-to-parent.md) | 外から始めるワークフローを、未完了の親の木へ原子的に加える | 承認（決定項 2・4 を 0103 で補足） |
| [0066](0066-resolve-code-calls-over-kairod.md) | コードワークフローの Resolve を、既存の kairod API へ接続する | 承認 |
| [0067](0067-parent-trees-over-kairod.md) | kairod の親子を耐久化し、親 shard で子の開始と親の終端を直列化する | 承認（決定項 4 の順序を 0083 で、決定項 5 を 0103 で置き換え） |
| [0068](0068-list-code-workflows-over-kairod.md) | kairod のコードワークフローを shard 横断で一覧する | 承認（決定項 2 の順序と cursor 比較を 0083 で置き換え） |
| [0069](0069-suspend-code-workflows-over-kairod.md) | kairod のコードワークフローを、期限付きの駆動権と起床通知で suspend できるようにする | 承認 |
| [0070](0070-kairod-owns-async-action-callbacks.md) | kairod が非同期 HTTP アクションのコールバックと期限切れを所有する | 承認 |
| [0071](0071-atomic-early-signals-over-kairod.md) | kairod の論理 Signal は耐久化した wait outcome を receipt とし、再送で二重配送しない | 承認 |
| [0072](0072-retry-unconfirmed-kairod-starts-by-run-id.md) | kairod で開始を確認できない実行は、同じ RunID で確認し直し、ワークフローの失敗にしない | 承認 |
| [0073](0073-drain-kairod-workers-before-planned-shutdown.md) | 計画停止では、kairod のworkerが新しい仕事を止め、実行中の結果を記録してから閉じる | 承認 |
| [0074](0074-adapt-durable-start-admission-to-storage.md) | 耐久開始の受け付けを保存先の処理能力に合わせ、開始前に過負荷を返す | 承認 |
| [0075](0075-negotiate-graceful-worker-drain-capability.md) | worker と kairod は graceful Drain の能力を接続ごとに合意してから使う | 承認 |
| [0076](0076-operational-measurements-are-nondurable-and-bounded.md) | 運用指標は実行記録から分離し、有界 cardinality の非耐久な計数・分布として公開する | 承認 |
| [0077](0077-runtime-destinations-weight-limits-and-retry-after.md) | 実行時に選んだ宛先へ、完了後の重みと再試行待ちを共有して適用する | 承認（一部を 0078 で置き換え） |
| [0078](0078-share-destination-rate-state-through-the-store.md) | 埋め込みランタイムは宛先の要求数・重み・再試行待ちを保存先でプロセス間共有できる | 承認 |
| [0079](0079-wake-sqlite-processes-with-local-notifications.md) | SQLite の別 process の決着はローカル通知で起こし、保存先を再読取して確定する | 承認 |
| [0080](0080-replay-code-workflows-from-records-without-effects.md) | 記録だけのリプレイは保存済みの呼び出しだけを読み、作用も実行状態も変えない | 承認 |
| [0081](0081-configurable-http-action-body-limit.md) | HTTP アクションの本文上限は配備ごとに設定し、安全な既定値と絶対上限を持つ | 承認 |
| [0082](0082-durable-explicit-registry-catalog.md) | 永続レジストリは版付きカタログとして耐久化し、現行計画を明示する | 承認 |
| [0083](0083-store-assigned-run-creation-order.md) | 列挙する実行は保存先が割り当てる作成序数で並べる | 承認 |
| [0084](0084-stop-diverged-replay-before-effects.md) | コードで書くワークフローのリプレイが記録から外れたら、作用のある新しい呼び出しを起こす前に止める | 承認 |
| [0085](0085-record-intent-when-a-step-is-admitted.md) | 実の作用のステップの意図は、上限や受け入れを通って実行器へ渡す直前に記録する | 承認 |
| [0086](0086-take-up-work-of-a-process-known-to-be-gone.md) | 埋め込みのランタイムは、いなくなったと確かめられたプロセスの仕事を、借用の期限を待たずに引き継ぐ | 承認 |
| [0087](0087-replicate-through-the-database.md) | kairod の複製は、自前で作らず、SQL の保存先のデータベースの複製に任せる | 承認 |
| [0088](0088-show-run-progress-from-recorded-events.md) | コードで書くワークフローの経過は、記録されたイベントだけから読み取り専用で公開し、手元のビューアで見せる | 承認 |
| [0089](0089-uncaught-cancellation-cancels-the-workflow.md) | 関数が呼び出しの取り消しを捕まえずに終わったら、ワークフローは失敗でなく取り消しとして終える | 承認 |
| [0090](0090-record-when-a-runs-state-is-no-longer-needed.md) | 実行の状態がもう要らなくなったことを実行のログに記録し、開始記録が退役した実行の後片付けはその記録で決める | 承認 |
| [0091](0091-sql-ownership-covers-all-durable-mutations.md) | SQL 保存先の所有権を、復旧と後片付けを含むすべての永続データの変更に適用する | 承認 |
| [0092](0092-identify-run-incarnations-across-tiers.md) | 再利用される実行 ID の各世代を識別し、独立したログの順序から世代を推定しない | 承認 |
| [0093](0093-a-failed-log-lane-holds-no-shared-admission.md) | ログが恒久的に失敗したレーンは止め、そのレーンの実行は共有の受付の枠を持たない | 承認 |
| [0094](0094-abandon-only-named-runs-and-log-the-decision.md) | 起動を止めた実行は、運用者が名指ししたときだけ諦め、その判断を実行のログに残す | 承認（2026-12-07。決定項 6 の一覧の保証範囲を 0096 で置き換え） |
| [0095](0095-keep-what-abandoned-runs-left-apart-from-their-logs.md) | 諦めた世代が残したデータの所属は、確かめた削除が済むまで耐久化し、その実行のログの退役とは切り離す | 承認（2026-12-07） |
| [0096](0096-record-unknown-run-data-while-its-evidence-is-readable.md) | 所属が分からないデータは、保全の根拠を読めるうちに目録へ記録し、一件ずつ中身と参照を確かめてから消す | 承認（2026-12-09） |
| [0097](0097-sdk-late-work-applies-only-to-its-run-generation.md) | 埋め込み SDK では、同じ実行 ID を使い直しても、旧実行から遅れて届いた処理は新しい実行の状態と借用を変えない | 承認（2026-12-14） |
| [0098](0098-rust-sdk.md) | Rust の SDK を、既存の 3 つの SDK と同じドメインの契約で足し、同じ kairo.wasm のコアと同じ検証で受け入れる | 承認（2026-12-14） |
| [0099](0099-a-run-keeps-the-definition-and-input-it-started-with.md) | コードで書くワークフローの実行は、開始時に確定した定義と入力で動かし続け、同じ RunID の再投入や同じ呼び出しへの到達は、残した入力のダイジェストと照合する | 承認（2026-12-15）。決定項 3 の一部は 0101 により、決定項 2・6 の一部は 0102 により、決定項 2・5 の一部は 0103 により置き換え |
| [0100](0100-a-run-keeps-the-call-id-rule-it-started-with.md) | 呼び出しの ID は入力を 1 回 JSON にしたテキストから求め、実行は開始時の呼び出しの ID の規則で最後まで動く | 0101 により置き換え |
| [0101](0101-call-id-rule-is-recorded-and-unversioned-runs-keep-their-sdks-rule.md) | 呼び出しの ID の規則は版として記録し、版のない実行は駆動する SDK のこれまでの規則で続ける | 承認（2026-12-15） |
| [0102](0102-kairod-derives-the-input-digest-when-a-run-finishes.md) | kairod は、コードで書くワークフローの実行の照合用ダイジェストを、実行が終わるときに開始時の入力から求め、終了マーカーにだけ残す | 承認（2026-12-17。決定項 1 の一部を 0103 で、決定項 3 の一部を 0104 で置き換え） |
| [0103](0103-kairod-checks-a-resubmission-before-it-changes-the-run.md) | kairod は、既存の実行への再投入と到達を、その投入の中で開始時の依頼と照合し、一致したときだけその世代の実行を進める | 承認（2026-12-17） |
| [0104](0104-a-graph-child-marker-records-that-it-is-a-graph-run.md) | 親を持つグラフの実行の終了マーカーは、グラフの実行であることを記録する | 承認（2026-12-17） |
| [0105](0105-kairod-refuses-to-resume-a-workflow-past-its-retention.md) | kairod は、自分の時計と保持の期間で、期間を過ぎたワークフローの再開と、期間をまたいで記録が消えた呼び出しの作り直しを拒む | 承認（2026-12-22） |
| [0106](0106-kairod-refuses-a-workflow-whose-start-time-is-not-recorded.md) | kairod は、開始時刻を記録から復元できないワークフローに、駆動を渡さず、新しい呼び出しを作らない | 承認（2026-12-25） |
| [0107](0107-a-settled-call-leaves-its-workflow-to-be-driven-in-the-store.md) | 決着した呼び出しの続きを動かす必要があることは、続きが動くまで保存先に残す | 承認（2026-12-26） |

0001〜0015 は v0 の実装時に下した判断を後からまとめて起票したもので、2026-10-01 に承認されました。
