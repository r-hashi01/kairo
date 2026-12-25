# クラッシュのあとで再開する

利用者のプロセスが途中で落ちても、同じ ID でワークフローをもう一度実行すれば、終わった呼び出しは記録された結果を返し、続きから進みます。実の作用は二度起きません（README：「Run any of them, kill it at any point, and run it again: the workflow resumes」）。

## Sub-features

- `resume-immediate`：落ちた直後に同じ ID で `k.run` すると、再開して結果を返す。
- `resume-after-lease`：借用の期限が切れてから `k.run` すると、再開して結果を返す。
- `resume-once`：どちらでも、`refund-payment` は再実行されない。
- `resume-timer`：落ちたときに進行中だった耐久タイマー（`ctx.sleep`）が、再開後に満了する。

## How to get to it (user POV)

- アプリのプロセスが落ちる（デプロイ、OOM、ホストの停止）。
- アプリを起こし直し、同じ `id` で `k.run` を呼ぶ。

## Driving it with kv.sh

Preconditions:

- `kv.sh doctor` が `doctor: ok`。

- **落とす。** プロセス 1 で `o-crash` を実行し（`refund-payment` のあと 3 秒の `ctx.sleep`）、`markers/o-crash.done` が出たら SIGKILL。`kv.sh journey crash-resume` が行う。`run-1.log` に `result` がない。`inspect-after-crash.json` で `kairo.call/kairo.sleep` が `running`。
- **すぐ再実行する。** プロセス 2 で同じ ID を実行。終了コード 0 と `{"refunded":"o-crash","approved":false}` を期待する。
- **期限切れのあとで再実行する。** プロセス 2 が結果を返さなかったときだけ、借用の期限（`KAIRO_VERIFY_LEASE_MS` + 500ms）を待ってプロセス 3 で実行する。結果が返り、`real-action-done` が出ない。
- **作用を数える。** `markers/` に `o-crash.done` がちょうど 1 つ。

## Gotchas

- 落ちた直後に同じ ID で `k.run` すると、落ちたプロセスの借用が切れて掃除（ADR 0059）が引き取るまで、プロセス 2 は待ってから再開します。以前は、その前に Node が終了コード 13 で終わっていました（#79、修正済み）。
- プロセス 3 が走ったら、`resume-immediate` の後退です。待ち時間を足して通すように変えないでください。
