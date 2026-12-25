<!-- 次のリリースの下書き。版を決めたら docs/releases/X.Y.Z.md に移す。Go・TypeScript・Python の SDK の対応（ADR 0105）がそろうまで、リリースしない。 -->

## ハイライト

- **保持の期間を過ぎたワークフローを、kairod が再開しない（#263、ADR 0105）：** kairod に接続した形で、終わった呼び出しの記録が消えた後にワークフローを再開すると、子のワークフローと実のアクションがもう一度実行されていました。いまは、開始から `-idempotency-ttl`（既定 24 時間）を過ぎたワークフローに、kairod が駆動を渡さず、新しい呼び出しも作りません。
- **開始時刻が記録に残っていないワークフローも、kairod が再開しない（#263、ADR 0106）：** これまでの kairod は、一部のワークフローの開始時刻を、ログの退役と再起動の後に失っていました。期間内かどうかを確かめられないので、同じように拒みます。**実際には期間内のワークフローも止まることがあります。更新の前に、次の節の確認をしてください。**

## アップグレード

### 更新の前：動いている子のワークフローを終わらせる

v0.6.1 以前の kairod で始まった次のワークフローは、更新の後に、期間内でも再開できなくなることがあります。

- **子のワークフロー**（Go・TypeScript・Python のどの SDK で作ったものも）。子が止まると、親も結果を待ったまま進みません。
- **v0.4.x の SDK で始めたワークフロー**（親も子も）。v0.4.x の SDK は、kairod に、一覧用の名前も親も送りません。
- **HTTP の API で、親も `workflow`（一覧用の名前）も付けずに投入した `kairo.workflow` の実行。**

親のない、名前の付いたワークフロー（v0.5.0 以降の SDK の `run` で始めたもの）は、開始時刻を失いません。ただし、上の子を待っていれば止まります。埋め込みのランタイムと、グラフの実行は対象外です。

対象のうち、どれが実際に開始時刻を失うかは、更新の前には分かりません。`created_at` が返っても、それは kairod のメモリの値で、記録に残っているとは限らないためです。そこで、動いている子は、すべて対象になりうるものとして扱ってください。

**1. 新しい投入を止めます。** ワークフローを動かしているプロセスは、残りを終わらせるために、まだ止めません。

**2. 終わっていないワークフローを確かめます。** 次のスクリプトを `unfinished.sh` に保存して、`KAIROD=http://127.0.0.1:8420 bash unfinished.sh` で実行します（`curl` と `jq` が要ります。読み取りだけで、何も変えません）。

```bash
set -euo pipefail
KAIROD=${KAIROD:-http://127.0.0.1:8420}

# 実行の一覧（JSON）のうち、終わっていないワークフローを表示し、その子をたどる
walk() {
	local rows run id children
	rows=$(jq -nc 'input | .[] | select(.plan == "kairo.workflow" and (.status == "running" or .status == "blocked")) | {run_id, parent, workflow, status}' <<<"$1")
	while read -r run; do
		[ -n "$run" ] || continue
		echo "$run"
		id=$(jq -r '.run_id | @uri' <<<"$run")
		children=$(curl -sSf "$KAIROD/v1/runs/$id/children")
		walk "$children"
	done <<<"$rows"
}

for status in running blocked; do
	roots=$(curl -sSf "$KAIROD/v1/runs?status=$status")
	walk "$roots"
done
echo "確認が終わりました"
```

- 1 行が 1 つのワークフローです。**`parent` が `null` でない行（子）が、対象になりうるものです。** `parent` が `null` の行だけなら、そのワークフローは終わらせなくてもかまいません。
- `確認が終わりました` が出なければ、途中で失敗しています。対象がないとは判断しないでください。

**3. 2 の結果に出ない実行を、投入した側で確かめます。** 次の実行は、動いていても 2 の結果に出ません。ID は投入した側だけが知っています。`status` が `running` か `blocked` なら、対象になりうるものです。

- v0.4.x の SDK で始めたワークフロー。
- 親も名前も付けずに、HTTP で投入した実行。
- `limits.max_duration` などの上限を付けて HTTP で投入した親が、上限で先に終わったときの、残った子。

```bash
curl -sS "$KAIROD/v1/runs/<ID を URL エンコードしたもの>" | jq '{run_id, status}'
```

**4. 対象を終わらせます。** 終わるのを待つか、取り消します。

- 取り消しは、SDK の `Cancel`（TypeScript と Python は `cancel`）に、いちばん上の親の ID を渡してください。子から順に取り消します。
- HTTP の `POST /v1/runs/{id}/cancel` は、終わっていない子（呼び出しと待ちを含む）があると `409` を返します。`GET /v1/runs/{id}/children` で子を調べ、下から順に取り消してください。
- 取り消しても、済んだ作用は元に戻りません。仕事が残っていれば、どこまで済んだかを確かめてから、更新の後に新しい ID で始めてください。

**5. 動かしているプロセスを止めて、2 と 3 をもう一度行います。** 動いているプロセスは、確かめた後にも新しい子を作れるためです。子の行が出なければ、kairod を更新します。

終わらせずに更新した場合、開始時刻を失ったワークフローは `running` のまま止まります。二重実行は起きません。扱いは「期間を過ぎたワークフローの扱い」と同じで、取り消して、新しい ID で始めてください。更新した kairod で始めたワークフローは、開始時刻を失いません。

### 順番：kairod を先に、その後で SDK を更新する

1. 前の節の確認をする。
2. kairod を更新する。
3. Go・TypeScript・Python の SDK を更新する。

逆の順番にしないでください。新しい SDK は自分では期間を判断しないので、古い kairod に接続すると、期間を過ぎた再開を誰も拒まず、実のアクションが二重に実行されえます。

### 更新の途中（新しい kairod と古い SDK）に起きること

- 古い SDK は、kairod の拒否（`422`、`resume_expired`）を知らず、一般の誤りとして扱います。
- **駆動している間に期間をまたいだ親のワークフローが、`running` のまま止まらず、失敗として終わることがあります。** 失敗で終わったワークフローは、SDK を更新しても元に戻りません。
- **開始時刻を失った子を待つ親は、期間内でも、古い SDK が再開すると失敗として終わります。** 「更新の前」の確認で子を終わらせておけば、起きません。
- この間も、kairod が呼び出しの作り直しを拒むので、二重実行は起きません。
- 期間をまたぐ失敗を避けるには、開始から `-idempotency-ttl` に近づいているワークフローを先に終わらせるか、kairod の更新の後、すぐに SDK を更新してください。

### 期間を過ぎたワークフローの扱い

開始時刻が記録に残っていないワークフローも、同じ扱いです。どちらなのかは、誤りと `run.stuck` の説明の末尾にある、kairod の理由で分かります（期間を過ぎた：`it started more than IdempotencyTTL ago`、開始時刻がない：`its records hold no start time`）。

- `running` のまま残り、合図が来ても進みません。終わらせるには取り消してください。
- **期間を過ぎただけでは、通知されません（既知の制約、#269）。** `run.stuck` が出るのは、kairod が何かを拒んだときだけです。
  - 出る場合：そのワークフローの ID を指定して `run` したとき。駆動している間に、新しい呼び出しや子のワークフローを拒まれたとき。
  - 出ない場合：合図を待ったまま期間を過ぎたとき。その後に合図が届いても、ID を指定して `run` するまで出ません。
  - `run.stuck` だけを監視の根拠にせず、`running` のワークフローの開始時刻も確かめてください（開始時刻が記録にない実行は、`created_at` が返りません）。
- 長く動かすワークフローがあるなら、`-idempotency-ttl` を、ワークフローの全体の長さより長くしてください。
- `-idempotency-ttl` は、動いているワークフローを終わらせてから変えてください。延ばしても、すでに消えた記録は戻りません。

### SDK の変更

- 期間を過ぎた再開と、開始時刻が記録にないワークフローの再開は、専用の誤りになります（Go：`ErrResumeExpired`・`ResumeExpiredError`、TypeScript と Python：`ResumeExpiredError`）。
- **TypeScript：** この場面で返していた `ResultLostError` は、`ResumeExpiredError` に変わります。`ResumeExpiredError` は `ResultLostError` の下位の種類ではないので、エラーの処理を直す必要があります（次の節）。
- **Python：** `ResumeExpiredError` は `ResultLostError` の下位の種類なので、これまでの `except ResultLostError` でも捕まえられます。
- 期間を指定する引数（TypeScript の `idempotencyTTL`、Python の `idempotency_ttl`）は、非推奨になり、効果がなくなります。
- 埋め込みのランタイムは変わりません。

### TypeScript：エラーの処理の移行

これまでは、期間を過ぎたワークフローの `run` が、`ResultLostError`（`lost: 'workflow'`）を直接投げていました。

```ts
try {
	await k.run('order', input, { id });
} catch (e) {
	if (e instanceof ResultLostError) await review(id); // 期間を過ぎた再開も、ここに来た
	else if (!(e instanceof Suspended)) throw e;
}
```

これからは、`suspend` では `Suspended`、`wait` では `StoppedError` が投げられ、その `cause` をたどると `ResumeExpiredError` があります。

```ts
import { ResultLostError, ResumeExpiredError, Suspended } from 'kairo-sdk';

function resumeExpired(e: unknown): ResumeExpiredError | undefined {
	for (; e instanceof Error; e = e.cause) if (e instanceof ResumeExpiredError) return e;
	return undefined;
}

try {
	await k.run('order', input, { id });
} catch (e) {
	const expired = resumeExpired(e);
	if (expired) await reviewExpired(id, expired.workflowId); // running のまま。もう進まない
	else if (e instanceof ResultLostError) await review(id); // 結果の消失。これまでどおり
	else if (!(e instanceof Suspended)) throw e; // Suspended：合図やタイマーを待っている
}
```

- **`Suspended` より先に調べてください。** 先に `Suspended` を「待っているだけ」として扱うと、期限切れを見落とします。
- **`expired.workflowId`** は、kairod が拒んだワークフローの ID です。未完了の子が拒まれたときは、子の ID になります。
- **対処：** 呼び出し先のシステムで、作用が済んでいるかを確かめます。そのうえで `k.cancel(id)` で取り消し、仕事が残っていれば、新しい ID で始めてください。

## Python の SDK：`close()` の修正（#277）

対象は、埋め込みのランタイムです。kairod に接続した形で変わるのは、止まった後の `ctx.workflow` が、子を作らずに `StoppedError` になることだけです。

- **動いていない実のアクションが、`close()` との競合で確認待ち（`blocked`）になることがありました。** 「始める」という記録だけが残り、処理を呼ばずに終わる場合があったためです。いまは、`close()` を始めた後は、その記録を新しく書きません。始めなかったアクションは、次のプロセスが始めます。すでに書いた場合は、必ず処理を始めます。
- **`close()` を呼ばなくても、同じことが起きていました。** `run` を待つタスクを取り消したとき（`asyncio.timeout`、`asyncio.wait_for` を含む）です。PostgreSQL では、確定（`COMMIT`）を待つ間の取り消しで、確定した記録を失敗と扱っていました。サスペンドモードでは、実行中の処理の結果も捨てていました。いまは、確定の結果を待ってから取り消しを伝え、処理の結果も記録します。
- **`close()` は、終わらないアクションの処理を待ちません。** これまで、待ちモードでは処理が戻るまで `close()` が戻りませんでした。いまは、処理に中止（`ctx.cancelled`）を伝え、置いていきます。取り消しを無視するワークフローの関数も、これまでどおり待ちません。
- **`close()` が戻った後に、バックグラウンドの書き込みは残りません。** 置いていった処理や関数が後で動いても、何も書きません。その関数からの `ctx.call`・`ctx.wait_for`・`ctx.workflow` は、`StoppedError` になります。
- **`close()` より先に終わっていた処理の結果は、記録してから閉じます。** これまでは、記録する前に `close()` が始まると結果を捨て、実のアクションが確認待ちになっていました。
- **PostgreSQL：** 確定の答えを受け取る前に接続が切れたときは、確定したかをデータベースに問い合わせます。これまでは、確定していても失敗とみなし、実のアクションが始まらないまま残ることがありました。数秒で分からなければ、これまでどおり失敗とみなします。
- **確認待ちを残したくなければ、`close()` の前に `drain()` を呼んでください。** `close()` だけでは、処理が終わる前の実のアクションは打ち切られ、これまでどおり確認待ちになります。
- **注意：** `close()` が戻った時点で、アクションの処理がまだ動いていることがあります。処理が使う接続などを片付けるのは、`drain()` が戻った後にしてください。アプリケーションが自分で呼んだ `run`・`signal`・`tick` は、`close()` が止めますが、戻るのは待ちません。`close()` の後に、駆動の権利を手放す書き込みなどが残ることがあります。

## Go の SDK：`Close` の修正（#273）

- **動いていない実のアクションが、`Close` との競合で確認待ち（`blocked`）になることがありました。** 埋め込みのランタイムで、「始める」という記録だけが残り、処理を呼ばずに終わる場合があったためです。いまは、`Close` を始めた後は、その記録を新しく書きません。すでに書いた場合は、必ず処理を始めます。
- **`Close` は、バックグラウンドで再開したワークフロー（`Suspend`）が止まるまで待ちます。** `Close` が戻った後に、それらの書き込みは残りません。
- **PostgreSQL：** 確定（`COMMIT`）を送った後にコンテキストが終わっても、結果を待ちます。これまでは、確定していても失敗と答えることがありました。
- 処理が始まった後に `Close` で打ち切った実のアクションは、これまでどおり確認待ちになります。残したくなければ、先に `Drain` を呼んでください。
- **注意：** `Close` を、ワークフローの関数、アクションの処理、バックグラウンドで動くものの観測（`Observe`）の中から呼ばないでください。自分自身の終了を待つことになり、戻りません。`Suspend` で再開したワークフローも、この対象になりました。コンテキストの終了を無視するワークフローの関数があると、`Close` はそれが戻るまで待ちます。
