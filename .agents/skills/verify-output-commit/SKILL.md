---
name: verify-output-commit
description: engine/shard.go の実の命令の保留や WAL の ack を変更するとき、不変条件 4 の解放順序を Go 実装で有界全探索する。
---

# 実の命令の出力コミット

意図が耐久化した命令だけを、記録順に一度ずつ解放する。先に外部作用が起きると、クラッシュ後に意図が見つからず再実行されうる。

## 実行

リポジトリのルートで次を実行する。検証時は Go 1.27.5（go.mod）と Python 3.15.3。標準ライブラリのみを使う。

    python3 .agents/skills/verify-output-commit/check.py

成功時は 14,253 列と PASS を確認する。実装との接続を確かめるときは同じコマンドに --mutant を付ける。Go の -overlay 内で ack の境界を 1 件緩め、trace=[1 2 3 4 5 -1] で released=2 want=1 と失敗することを確認し、通常版を再実行する。ビルド失敗は反例に数えない。作業ツリーは変更しない。

## 対象と限界

同期確認コミット e2c4def3aa6fbe12eee1ca3598d21d72f3f79d9a。ADR 0004・0085 と engine/shard.go の admitted（record 後に hold する前提）、hold、holdAt、ack、release の入口を確認する。次の差分があれば未コミット分も含め再照合する。

    git diff e2c4def3aa6fbe12eee1ca3598d21d72f3f79d9a -- engine/shard.go

単一シャードの TierFile ログを空から開始する。正数は別々の実行の意図の LSN、0 は保留を伴わない別の記録、負数は絶対値までの成功 ack。最大 5 記録と、書き込み済み範囲で単調増加する全 ack（まとめて確定する場合を含む）を全順序で列挙する。シャードが各メッセージを処理し終えた時点ごとに、入力列から求めた確定済みの実行と LSN の列を、実際の解放列と比較する。

probe.go.txt は record 済みの状態を用意し、実装の hold と ack を呼ぶ。check.py は hAdmitted の release 入口で観測して戻る。実際の記録、失敗通知、同じ実行の複数命令、キャンセル、退避、圧縮、ワーカーへの配送、再起動は範囲外。配送の確認には go test ./engine -run '^TestRealCommandWaitsForDurableIntent$' も使う。

## 反例と保守

trace を左から読み、どの意図まで確定し、何が余分に解放されたか、または何が欠けたかを報告する。実装でこの順序が可能か、観測点と省略した副作用が今も妥当かを確認する。例の反例では LSN 1 までしか確定していないのに 2 も解放した。実在する違反は検査を緩めず報告する。仕様変更時は ADR と照合し、列挙・期待値・反例を再検証する。新しいコミットと検査の対応を確認した後だけ、上の同期確認コミットと差分コマンドを更新する。
