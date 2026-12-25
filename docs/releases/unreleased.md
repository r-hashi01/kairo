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

- `running` のまま残り、`run.stuck` で知らせます。合図が来ても進みません。終わらせるには取り消してください。
- 長く動かすワークフローがあるなら、`-idempotency-ttl` を、ワークフローの全体の長さより長くしてください。
- `-idempotency-ttl` は、動いているワークフローを終わらせてから変えてください。延ばしても、すでに消えた記録は戻りません。

### SDK の変更

- 期間を過ぎた再開は、専用の誤りになります（Go：`ErrResumeExpired`・`ResumeExpiredError`、TypeScript と Python：`ResumeExpiredError`）。
- **TypeScript：** この場面で返していた `ResultLostError` は、`ResumeExpiredError` に変わります。`ResumeExpiredError` は `ResultLostError` の下位の種類ではありません。
- **Python：** `ResumeExpiredError` は `ResultLostError` の下位の種類なので、これまでの `except ResultLostError` でも捕まえられます。
- 期間を指定する引数（TypeScript の `idempotencyTTL`、Python の `idempotency_ttl`）は、非推奨になり、効果がなくなります。
- 埋め込みのランタイムは変わりません。
