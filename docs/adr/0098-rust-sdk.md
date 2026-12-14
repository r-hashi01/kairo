# 0098. Rust の SDK を、既存の 3 つの SDK と同じドメインの契約で足し、同じ kairo.wasm のコアと同じ検証で受け入れる

- 状態: 提案
- 日付: 2026-12-14

## 背景

kairo の埋め込みの SDK は、Go・TypeScript・Python の 3 つである（ADR 0049、0051、0058）。どれも、次のものを共有している。

- **純粋なコア：** 状態の遷移は、Go の `wasmcore` だけが行う。TypeScript と Python は、同じコアを WASM（`kairo.wasm`）として読み込む（ADR 0051）。Go は、WASM を通さずに直接呼ぶ（ADR 0058）。
- **WASM の取り決め：** `kairo.wasm` は WASI preview1 のモジュールで、`kairo_abi_version` などの関数を出す。SDK は読み込むときに ABI の版を照合する。同じ ABI の版の中では、関数を足すだけで、変えたり消したりしない。
- **保存形式：** 3 つの SDK は同じ表（`run`・`event`・`timer`・`lease` ほか）と同じ SQL の条件を使い、同じデータベースの同じ実行を扱える（ADR 0058）。作成序数（ADR 0083）と実行の世代（ADR 0097）も、3 つで同じ列と同じ意味である。
- **呼び出しの ID：** 呼び出しの ID は、種類と正規化した JSON の入力の hash で決まる（ADR 0049）。正規化は JavaScript の `JSON.stringify` と 1 文字ずつ同じでなければならず、言語ごとの既定の JSON の書き方では合わない（ADR 0058 の追記）。言語共通の正解は `sdk/testdata/callids.jsonl` にある。
- **配布：** SDK は、同梱の `kairo.wasm` とともに、リポジトリで 1 つの版（`VERSION`）として、タグからの 1 本のリリースで出す（ADR 0057）。
- **検証：** 共通のドメインモデル（`docs/domain-model.ja.md`）を TLA+ にし、TLC の反例を各 SDK の実装の上で再生して確かめている。
  - 実行の世代の分離（ADR 0097）のモデルは、Go で再生している。TypeScript と Python で再生する作業も進んでいる。
  - TLC の軌跡は、今は `sdk/go/testdata/` の下にある。

Rust の SDK を足す予定がある。Rust で書かれたサービスやエージェントから、ほかの言語と同じワークフローを、同じデータベースの上で動かせるようにするためである。足すときに、次のことを決める必要がある。

- 既存の契約を、どう同じに保つか。
- コアをどう動かすか。
- 非同期の実行と、リプレイの決定性をどう両立させるか。
- 依存と配布をどうするか。
- 何をもって受け入れるか。

確かめた外部の事実は、次のとおりである（2026-12-14 確認、参照を見よ）。

- crates.io の名前は、`kairo` が別のパッケージで使われており、`kairo-sdk` は空いている。
- crates.io が受け付ける `.crate` の大きさの上限は 10MB である。手元で作った `kairo.wasm` は 5,848,450 バイトで、gzip で約 1.6MB になる。
- crates.io は、GitHub Actions からの信頼された発行（Trusted Publishing、OIDC）を受け付ける。最初の版は手で公開し、その後にリポジトリを結び付ける。
- wasmtime の Rust の crate（`wasmtime`、`wasmtime-wasi`）は、WASI preview1 のモジュールを、同期と非同期の両方で動かせる。

## 決定

### 決定項 1（Rust の SDK は、既存の 3 つの SDK と同じドメインの契約を満たす）

Rust の SDK は、Go・TypeScript・Python の SDK と同じ契約を満たす。契約の範囲は、`docs/domain-model.ja.md` の「共通の約束」と、それを決めた ADR である。少なくとも次のものを含む。

- 呼び出しの同一性と、呼び出しの ID の規則（ADR 0049。正規化は `JSON.stringify` と同じ）。
- 結果の確定、作用の型と再実行の条件（不変条件 5、ADR 0035、0085）。
- 借用と回復（ADR 0051、0059、0062、0086）。
- 結果を適用できる実行（ADR 0097）。
- 終わった実行の削除と作成序数（ADR 0054、0083）。
- HTTP(S) のアクションの取り決め（ADR 0052）。

Rust の SDK だけの意味は作らない。Rust の SDK で契約の不足が見つかったら、契約を変える ADR を書き、4 つの SDK で同時に変える。

### 決定項 2（コアは、ほかの SDK と同じ kairo.wasm を、Rust の中の WASM のランタイムで動かす）

Rust の SDK は、状態の遷移を自分で実装しない。TypeScript・Python と同じ版の `kairo.wasm` を同梱し、プロセスの中の WASM のランタイムで動かす。

- WASM のランタイムは wasmtime（WASI preview1）にする。Python の SDK と同じ系列のランタイムである。
- 読み込むときに、ABI の版と、必要な関数があることを照合する（ほかの SDK と同じ規則）。

### 決定項 3（API は非同期とし、ワークフローの関数は決定的な順で動かす）

- 公開の API は、`async` の関数にする。非同期のランタイムは tokio を前提にする。
- アクションの handler は、`async` の関数として登録する。入力と出力は、serde で型を付け、JSON で記録する（ほかの言語と同じ）。
- ワークフローの関数は、呼び出しの番号（呼び出しの ID の `n`）が決定的になるように動かす。
  - 1 つのワークフローの駆動は、その関数の future を 1 つの実行の文脈で順に進める。ワークフローの中で、任意の task を起こしてはならない。起こした場合は、リプレイが記録から外れたとして止める（ADR 0084）。
  - 並列は、SDK が用意する並列の API で書く。採番は Go の SDK と同じ「枝」の規則にする。並列の中の呼び出しは、言語をまたいで同じワークフローを続けられる範囲に入らない。これは Go と同じ制約である（ADR 0058 の追記）。
- 取り消し、サスペンドモードでの中断、待ち、眠り、子のワークフローは、ほかの SDK と同じ意味の操作として用意する。

### 決定項 4（保存形式は、ほかの SDK と同じ表と同じ SQL の条件にする）

- 保存先は SQLite と PostgreSQL の 2 つと、テスト用のメモリの保存先にする。
- 表、列、索引、トランザクションの中の条件（借用の置き換え、世代の照合、親の照合、作成序数の割り当てなど）は、ほかの 3 つの SDK と同じにする。
- Rust のプロセスが、Go・TypeScript・Python のプロセスと、同じデータベースの同じ実行を扱えるようにする。
- 表を変える変更は、4 つの SDK で同時に行う。Rust の SDK だけで、表を先に変えたり、表の外に状態を持ったりしない。

### 決定項 5（依存は Rust の SDK の package に閉じ、本体のモジュールには足さない）

- Rust の SDK は、リポジトリの `sdk/rust` に、独立した Cargo の package として置く。
- 本体の Go のモジュール（標準ライブラリだけ、ADR 0018）には、何も足さない。
- この ADR で承認を求める依存は、次のとおりである。
  - `wasmtime` と `wasmtime-wasi`（コアの実行）
  - `tokio`（非同期の実行）
  - `serde` と `serde_json`（入力と出力の型と JSON）
  - `sha2`（呼び出しの ID）
  - `hmac`（HTTP(S) のアクションの署名）
  - `getrandom`（ID・世代・トークンの乱数）
  - `sqlx`（SQLite と PostgreSQL。Cargo の feature で選び、既定では含めない）
- これら以外の依存を足すときは、利用者の了承を得る。

### 決定項 6（配布は crates.io の kairo-sdk とし、ほかの SDK と同じ版と同じリリースで出す）

- crate の名前は `kairo-sdk` とする（ライブラリの名前は `kairo_sdk`）。
- 版は、リポジトリ直下の `VERSION` に合わせる（ADR 0057）。
- crate には、同じコミットから作った `kairo.wasm` を同梱する。リリースで、その sha256 がほかの SDK に同梱したものと同じであることを確かめる。
- 公開は、タグからのリリースのワークフローだけで行い、crates.io の信頼された発行（OIDC）を使う。
  - 名前を確保するための最初の版だけは、利用者が手で公開する。これは、npm で認めた例外と同じ扱いである（ADR 0057 の追記）。

### 決定項 7（受け入れの条件）

Rust の SDK は、次のすべてを満たしたときに受け入れる。

1. 言語共通の呼び出しの ID の正解（`sdk/testdata/callids.jsonl`）と一致する。
2. 言語をまたぐテストで、同じデータベースの同じ実行を続けられる。Go が始めたワークフローを Rust が続ける場合と、その逆の場合である。続けた側は、終わった呼び出しをもう一度動かさない。
3. Go の SDK の振る舞いの一式（`kairotest` の内容）と同じ振る舞いのテストが、メモリ・SQLite・PostgreSQL で通る。
4. 共通の検証の仕組みが各 SDK に与える TLC の軌跡（反例と正の軌跡）を、すべて Rust の実装の上で再生し、同じ不変条件が成り立つ。
   - 旧い規則を戻すと対応する軌跡が落ちることも、ほかの SDK と同じ手順で確かめる。
5. リリースの手順で、crate の中の `kairo.wasm` の sha256 が、ほかの SDK のものと同じであることを確かめる。

### 決定項 8（言語共通の検証の資産は、言語の SDK の外に置き、言語を足せる形にする）

- 言語に依らない検証の資産は、`sdk/testdata/` の下に置く。Go の SDK の下（`sdk/go/testdata/`）には置かない。
  - 対象は、TLC の軌跡と、呼び出しの ID の正解などである。
  - 一つの言語の SDK の下に置くと、ほかの言語がその SDK の配置に依存し、言語を足すたびに参照が増えるためである。
  - 呼び出しの ID の正解は、すでにこの形になっている（ADR 0058 の追記）。
- 共通の検証のスクリプトは、言語ごとの再生を差し込める形にする。モデルの検査（TLC）と軌跡の書き出しは 1 回だけ行い、各言語の再生は同じ軌跡を読む。Rust の SDK を足すときは、Rust の再生を 1 つ足すだけで済むようにする。

### この ADR で決定しないこと

- 公開の API の名前と形の細部、crate の feature の名前、依存の版、Rust の最小の版（MSRV）。実装の PR で決め、この ADR に追記する。
- kairod をバックエンドにする形（Go の `Connect` に当たるもの）。必要になったら別に決める。
- グラフの API（ADR 0049 の 1）。
- HTTP のフレームワーク（axum・hyper など）への組み込み。HTTP(S) のアクションの受け口は、フレームワークに依らない形で用意する。各フレームワークへの組み込みは決めない。
- Windows への配布。
- Rust の SDK の性能の目標。計測は既存のベンチの方法で行うが、受け入れの条件にはしない（ADR 0056）。

## 結果

- **良い影響：**
  - Rust のサービスやエージェントが、ほかの 3 つの言語と同じワークフローを、同じデータベースで動かせる。言語をまたいで、同じ実行を続けられる。
  - 状態の遷移は 1 つのコア（`wasmcore`）のままで、意味のずれが起きにくい。
  - 言語共通の検証の資産と仕組みが、言語を足せる形になる。Rust を含めて、4 つの SDK を同じ反例で確かめられる。
- **悪い影響：**
  - 表、呼び出しの ID、HTTP(S) のアクションの取り決めを変える変更は、4 つの SDK で同時に行う必要がある。変更の費用が増える。
  - wasmtime は大きな依存で、利用者のビルドの時間とバイナリの大きさが増える。
  - リリースの手順に、crates.io の公開と照合が加わる。
  - crates.io の 10MB の上限があるので、`kairo.wasm` が大きくなると同梱できなくなりうる。
- **中立な影響：**
  - コアの ABI、表の形、既存の 3 つの SDK の公開の API は変わらない。
  - TLC の軌跡の置き場所が `sdk/testdata/` に移る。Go の再生は、読む場所が変わる。
- **新しく守る制約：**
  - 4 つの SDK で、同じ契約、同じ表、同じ呼び出しの ID の規則を保つ。
  - 言語共通の検証の資産は `sdk/testdata/` に置く。
  - Rust の SDK の依存は、決定項 5 の範囲に限る。

## 検討した代替案

- **コアを Rust で書き直す：** WASM のランタイムが要らず速くなる。しかし、状態の遷移が 2 つの実装に分かれ、意味がずれるおそれがある。3 つの SDK が 1 つのコアを共有している利点を失う。
- **Go のコアを C の共有ライブラリにして、Rust から直接呼ぶ：** WASM を通さずに速くなる。しかし、利用者のビルドに Go の道具と cgo が要る。各環境向けのクロスコンパイルと配布が難しくなり、1 つのプロセスに Go のランタイムが同居する。
- **wasmtime 以外の WASM のランタイム（wasmer、wasmi）を使う：**
  - wasmi は純粋な Rust のインタープリターで依存が軽いが、遅い。
  - wasmer は同じ形で使えるが、Python の SDK と同じ系列の wasmtime のほうが、動作の差を調べやすい。
  - 既定は wasmtime にし、ほかのランタイムに替える差し込み口は、この ADR では決めない。
- **同期の API にする：** 利用者の多くは tokio の上で動く。同期の API では、待ちや眠りのたびにスレッドを止めることになる。非同期の API の上に同期の薄い包みを作ることは、妨げない。
- **言語共通の検証の資産を Go の SDK の下に置き続ける：** 移す費用はない。しかし、ほかの言語が Go の SDK の配置に依存し続ける。言語を足すたびに、その依存が増える。

## 関連する ADR

- ADR 0049 の 2（コードで書くワークフローの API）：Rust の SDK も、同じ API の形と呼び出しの ID の規則に従う。
- ADR 0051 の「段階 1: WASM のコア」：Rust の SDK は、同じ `kairo.wasm` を読み込む。
- ADR 0058 の決定（Go の SDK）と追記（呼び出しの ID の正規化、`Parallel` の枝）：保存形式の共有と、並列の採番の規則を、Rust でも同じにする。
- ADR 0057 の決定（配布の形）と追記（版を 1 か所で持つ、npm の最初の 1 回の例外）：crates.io を、同じ版と同じリリースに加える。
- ADR 0018 の決定：依存のある実装を本体のモジュールの外に置く考え方を、Rust の SDK にも当てはめる。
- ADR 0084 の決定項 1（作用のある新しい呼び出しは、記録から外れていないと確かめてから作る）：ワークフローの中で task を起こした場合の扱い。
- ADR 0097 の決定項 1〜4：Rust の SDK も、実行の世代を同じ列と同じ照合で扱う。
- ADR 0083 の決定項 1（保存先が初回作成を直列化した順に序数を割り当てる）：Rust の SDK も、同じ序数を割り当てる。
- ADR 0056 の決定：性能を合否の条件にしない。

## 参照

- [crates.io の API: kairo](https://crates.io/api/v1/crates/kairo)（2026-12-14 確認）：`kairo` の名前は、別のパッケージ（0.2.1）が使っている。
- [crates.io の API: kairo-sdk](https://crates.io/api/v1/crates/kairo-sdk)（2026-12-14 確認）：404。`kairo-sdk` の名前は空いている。
- [The Cargo Book: Publishing on crates.io](https://doc.rust-lang.org/cargo/reference/publishing.html)（2026-12-14 確認）：`.crate` の大きさの上限が 10MB であること。
- [RFC 3691: Trusted Publishing for crates.io](https://rust-lang.github.io/rfcs/3691-trusted-publishing-cratesio.html)（2026-12-14 確認）：crates.io の信頼された発行の仕組み。
- [Rust Forge: Trusted Publishing](https://forge.rust-lang.org/infra/docs/trusted-publishing.html)（2026-12-14 確認）：最初の版を手で公開してから、リポジトリを結び付ける手順。
- [wasmtime_wasi::p1](https://docs.wasmtime.dev/api/wasmtime_wasi/p1/index.html)（2026-12-14 確認）：wasmtime が WASI preview1 のモジュールを、同期と非同期で動かせること。
- [kairo の cmd/kairo-wasm](https://github.com/r-hashi01/kairo/tree/338d7d2/cmd/kairo-wasm)（2026-12-14 確認）：`kairo.wasm` の出す関数と ABI の照合の規則。
- [kairo の sdk/testdata/callids.jsonl](https://github.com/r-hashi01/kairo/blob/338d7d2/sdk/testdata/callids.jsonl)（2026-12-14 確認）：言語共通の呼び出しの ID の正解。
- [kairo の scripts/qualification/README.md](https://github.com/r-hashi01/kairo/blob/338d7d2/scripts/qualification/README.md)（2026-12-14 確認）：TLC のモデルと、その軌跡の再生。
