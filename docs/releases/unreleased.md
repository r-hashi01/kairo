<!-- 次のリリースの下書き。版を決めたら docs/releases/X.Y.Z.md に移す。Go・TypeScript・Python の SDK の対応（ADR 0105）がそろうまで、リリースしない。 -->

## ハイライト

- **保持の期間を過ぎたワークフローを、kairod が再開しない（#263、ADR 0105）：** kairod に接続した形で、終わった呼び出しの記録が消えた後にワークフローを再開すると、子のワークフローと実のアクションがもう一度実行されていました。いまは、開始から `-idempotency-ttl`（既定 24 時間）を過ぎたワークフローに、kairod が駆動を渡さず、新しい呼び出しも作りません。

## アップグレード

### 順番：kairod を先に、その後で SDK を更新する

1. kairod を更新する。
2. Go・TypeScript・Python の SDK を更新する。

逆の順番にしないでください。新しい SDK は自分では期間を判断しないので、古い kairod に接続すると、期間を過ぎた再開を誰も拒まず、実のアクションが二重に実行されえます。

### 更新の途中（新しい kairod と古い SDK）に起きること

- 古い SDK は、kairod の拒否（`422`、`resume_expired`）を知らず、一般の誤りとして扱います。
- **駆動している間に期間をまたいだ親のワークフローが、`running` のまま止まらず、失敗として終わることがあります。** 失敗で終わったワークフローは、SDK を更新しても元に戻りません。
- この間も、kairod が呼び出しの作り直しを拒むので、二重実行は起きません。
- 避けるには、開始から `-idempotency-ttl` に近づいているワークフローを先に終わらせるか、kairod の更新の後、すぐに SDK を更新してください。

### 期間を過ぎたワークフローの扱い

- `running` のまま残り、合図が来ても進みません。終わらせるには取り消してください。
- **期間を過ぎただけでは、通知されません（既知の制約、#269）。** `run.stuck` が出るのは、kairod が何かを拒んだときだけです。
  - 出る場合：そのワークフローの ID を指定して `run` したとき。駆動している間に、新しい呼び出しや子のワークフローを拒まれたとき。
  - 出ない場合：合図を待ったまま期間を過ぎたとき。その後に合図が届いても、ID を指定して `run` するまで出ません。
  - `run.stuck` だけを監視の根拠にせず、`running` のワークフローの開始時刻も確かめてください。
- 長く動かすワークフローがあるなら、`-idempotency-ttl` を、ワークフローの全体の長さより長くしてください。
- `-idempotency-ttl` は、動いているワークフローを終わらせてから変えてください。延ばしても、すでに消えた記録は戻りません。

### SDK の変更

- 期間を過ぎた再開は、専用の誤りになります（Go：`ErrResumeExpired`・`ResumeExpiredError`、TypeScript と Python：`ResumeExpiredError`）。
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

## Go の SDK：`Close` の修正（#273）

- **動いていない実のアクションが、`Close` との競合で確認待ち（`blocked`）になることがありました。** 埋め込みのランタイムで、「始める」という記録だけが残り、処理を呼ばずに終わる場合があったためです。いまは、`Close` を始めた後は、その記録を新しく書きません。すでに書いた場合は、必ず処理を始めます。
- **`Close` は、バックグラウンドで再開したワークフロー（`Suspend`）が止まるまで待ちます。** `Close` が戻った後に、それらの書き込みは残りません。
- **PostgreSQL：** 確定（`COMMIT`）を送った後にコンテキストが終わっても、結果を待ちます。これまでは、確定していても失敗と答えることがありました。
- 処理が始まった後に `Close` で打ち切った実のアクションは、これまでどおり確認待ちになります。残したくなければ、先に `Drain` を呼んでください。
- **注意：** `Close` を、ワークフローの関数、アクションの処理、バックグラウンドで動くものの観測（`Observe`）の中から呼ばないでください。自分自身の終了を待つことになり、戻りません。`Suspend` で再開したワークフローも、この対象になりました。コンテキストの終了を無視するワークフローの関数があると、`Close` はそれが戻るまで待ちます。
