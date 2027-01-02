# Klestra v1.1 Embedded Quorum

Kotlin Multiplatform で組み込み利用する、固定メンバー構成の簡易 Raft エンジンです。
JVM ターゲットを設定し、選挙・ログ複製のロジックを `commonMain` に配置しています。

## ビルドと実行

- JDK 17（`JAVA_HOME` を設定）
- Gradle 8.14（同梱 Wrapper で固定）
- Kotlin 2.2.20（要件の Kotlin 1.9+ を満たします）

Kotlin と Gradle の組み合わせは [Kotlin 公式の互換性表](https://kotlinlang.org/docs/gradle-configure-project.html) に基づきます。
初回は Gradle と Maven Central の依存関係を取得するため、ネットワーク接続が必要です。

```bash
./gradlew build
./gradlew jvmTest
./gradlew runDemo
```

Windows では `gradlew.bat` を使用します。`runDemo` は 3 ノード間で RPC をメモリ内配送し、
自動選出後に `put greeting=hello` が全ノードでコミットされたことを検証します。

## 構成

```text
src/commonMain/kotlin/dev/kigawa/klestra/
  KlestraConfig.kt       CRD 形式の設定・メンバー定義
  AgentMode.kt           4 つの動作モード
  ElectionPolicy.kt      Automatic 選挙ポリシー
  LogCompaction.kt       ログ圧縮（スナップショット）ポリシー
  ConsensusMessage.kt    JSON 化可能な Raft RPC とログ
  PersistentState.kt     永続化する状態（任期・投票・ログ・コミット位置・スナップショット）
  ConsensusEngine.kt     選挙・ハートビート・複製・コミット・ログ圧縮
src/commonTest/kotlin/dev/kigawa/klestra/
  ConsensusEngineTest.kt 選挙、分断、ログ修復、設定、永続化のテスト
  PreVoteTest.kt         PreVote のテスト
  LogCompactionTest.kt   ログ圧縮とスナップショットによる修復のテスト
  RaftSafetyTest.kt     ランダム化した障害注入による安全性のテスト
  TestCluster.kt         テスト用のメモリ内トランスポート
src/jvmMain/kotlin/dev/kigawa/klestra/
  K8sMain.kt             Kubernetes 向けエントリポイント（状態をディスクに保存、ピアとの TCP 接続）
  NodeHealth.kt          readiness の判定（リーダーとの疎通・過半数の応答）
  NodeMetrics.kt         /metrics の Prometheus テキスト出力
  Main.kt                3 ノードの実行例
src/jvmTest/kotlin/dev/kigawa/klestra/
  NodeHealthTest.kt      readiness のテスト
  NodeMetricsTest.kt     /metrics 出力のテスト
  PeerSenderTest.kt     ピア接続の切断検知と再接続のテスト
```

## 設定データ

`KlestraConfig` は Kubernetes カスタムリソース形式のシリアライズ可能なデータ型です。
このプロジェクトは CRD の OpenAPI スキーマや Kubernetes コントローラーをインストールしません。
リソースの API バージョン `v1alpha1` とライブラリのバージョン `1.1.0` は別です。

```json
{
  "apiVersion": "klestra.kigawa.dev/v1alpha1",
  "kind": "KlestraConfig",
  "metadata": { "name": "example", "namespace": "default" },
  "spec": {
    "nodeId": "node-1",
    "members": [
      { "id": "node-1", "endpoint": "memory://node-1", "voting": true },
      { "id": "node-2", "endpoint": "memory://node-2", "voting": true },
      { "id": "node-3", "endpoint": "memory://node-3", "voting": true }
    ],
    "electionPolicy": {
      "type": "Automatic",
      "minTimeoutMillis": 300,
      "maxTimeoutMillis": 600,
      "heartbeatIntervalMillis": 100
    },
    "logCompaction": {
      "type": "Automatic",
      "thresholdEntries": 1024,
      "keepEntries": 128
    }
  }
}
```

`Json.decodeFromString<KlestraConfig>(text)` で読み込めます。全ノードで同じメンバー一覧を使い、
`spec.nodeId` を自分の ID に変更します。ID の重複、ローカルノードの欠落、投票者が 0 の構成、
無効なタイムアウトは生成・デコード時に拒否します。`endpoint` はホスト側の通信実装用で、
エンジンは接続を開始しません。

`logCompaction` は既定で `Automatic` です。ログが `thresholdEntries` 件を超えると、コミット済みの前方部分を
スナップショットに畳み込み、末尾 `keepEntries` 件だけをログに残します。`{"type": "Disabled"}` で無効化できます。

## 4 モードと自動選挙

| AgentMode | 動作 |
| --- | --- |
| `FOLLOWER` | 投票し、リーダーからのログを受信する |
| `CANDIDATE` | 任期を増やして自己投票し、他の投票者に投票を要求する |
| `LEADER` | ハートビートを送り、コマンドを複製する |
| `OBSERVER` | `voting=false` のメンバー。ログを受信するが、投票・立候補しない |

`ElectionPolicy.Automatic` は選挙ごとに範囲内の待機時間をランダムに選びます。
有効なハートビートの受信または投票の許可で待機時間をリセットし、期限切れなら自動的に選挙を開始します。
ログの新しさと任期ごとに 1 候補への投票を検証し、重複した票は数えません。
過半数は **投票者数 / 2 + 1** で、Observer は含みません。

期限切れのノードは最初に `PreVote` を投票者へ送り、過半数の「次の任期で投票してよい」という応答を得てから
任期を進めて本選挙（`RequestVote`）を始めます。最小選挙タイムアウト以内にリーダーからハートビートを
受けている投票者とリーダー自身は `PreVote` を拒否し、`PreVote` を受けても誰の任期・投票・ログも変わりません。
そのため、負荷で一時的にタイムアウトしたフォロワーや、起動直後でまだリーダーを聞いていない新しい Pod が
健全なリーダーを交代させることはありません。リーダーが実際に失われた場合は、最小選挙タイムアウトを
過ぎた投票者が `PreVote` を許可するため、最初にタイムアウトしたノードがそのまま選出されます
（ハートビートの到着順によってはもう 1 回のタイムアウトを要することがあります）。

## アプリケーションへの組み込み

```kotlin
val config = KlestraConfig(
    metadata = ObjectMeta("example"),
    spec = KlestraSpec(
        nodeId = "node-1",
        members = listOf(QuorumMember("node-1", "memory://node-1")),
    ),
)
val engine = ConsensusEngine(config)
engine.tick(600) // この単一投票者構成ではリーダーになる
engine.propose("put greeting=hello")
check(engine.committedCommands == listOf("put greeting=hello"))
```

複数ノードでは、アプリケーションが以下を単一のイベントループ上で実行します。

1. 経過時間（ミリ秒）を `tick(elapsedMillis)` に渡す。
2. 戻り値の `OutboundMessage` をそれぞれ `to` に配送する。
3. 受信側の `receive(senderId, message)` に渡し、その戻り値も配送する。
4. リーダーに対して `propose(command)` を呼び、戻り値の RPC を配送する。

`propose` はローカルログへの追加を行います。戻った時点で複数ノードへのコミットを保証しません。
投票者の過半数への複製を確認すると `commitIndex` が進みます。
アプリケーションは `log` と `commitIndex` を読み、未適用のコミット済みエントリーを順番に適用します。
インデックスは 1 始まりで、0 は空ログを示します。ログが圧縮されると `log` はスナップショットより後の
エントリーだけになり、`log[k]` の絶対インデックスは `snapshotIndex + k + 1` です。各リーダー任期の開始時には
`command=null` の no-op を追加し、過去の任期のログも安全にコミットできるようにします。
`committedCommands` は no-op を除いたコマンド一覧のスナップショットです。

## ログ圧縮とスナップショット

コミット済みのログは前方から順にスナップショットへ畳み込まれ、ログには末尾の数件だけが残ります。
このエンジンのスナップショットは「コミット済みコマンドの列」そのものなので、`committedCommands` は
圧縮の前後で変わりません。`compactLog(keepEntries)` で任意のタイミングでも圧縮できます。

圧縮で失われたエントリーを必要とするピア（遅れていたノードや、状態を失ってやり直したノード）には、
リーダーは AppendEntries の代わりに `InstallSnapshot` を送ります。受け側は自分のコミット位置より先の
スナップショットだけを適用し、対応する `AppendResponse` で応答します。

## 実装範囲

- `ConsensusEngine` 単体はメモリ内のみです。永続化は `persistentState()` で保存用の状態を取得し、`initialState` に渡して復元します（任期、投票、ログ、commitIndex、ログ圧縮のスナップショット）。
  `K8sMain` は `KLESTRA_DATA_DIR/raft-state.json` に保存し、再起動時に復元します。書き込みは専用スレッドで非同期に行い（最新スナップショットのみを temp ファイルに書いて atomic rename）、ディスクが遅くても選挙のティックは止まりません。fsync はしません。
- 保存は応答の送信より後なので、クラッシュ時には応答済みのエントリーや投票が失われることがあります。Raft は「保存してから応答」を
  前提にしているため、3 ノードでは失ったノードともう 1 台で新しいリーダーが選ばれると、かつてコミットされたエントリが上書きされ得ます。
  現在のハートビート（no-op）用途では問題になりませんが、失ってはいけないデータには保存完了を待つ構成が必要です。
- メンバー構成は固定です。動的な参加・離脱は未実装です。
- スナップショットはコミット済みコマンドの列だけで、利用側の状態機械のデータは含みません。
  圧縮が一度でも起きた後は、スナップショットを解釈できない旧バージョンへ戻せません。
- 通信、認証、再送のスケジューリング、状態機械への適用は利用側が担当します。`K8sMain` のピア接続は単方向の TCP で、
  相手の終了を読み取り専用の監視スレッドと keepalive で検知して再接続します。ピアが別アドレスに置き換わったときは、
  相手からの着信アドレスと比較して古い接続を張り直し、名前解決が追いつく前にそのアドレスへ直接接続します
  （`JAVA_TOOL_OPTIONS` で DNS キャッシュを 5 秒に短縮）。
  RPC は信頼されたメンバーから届く前提で、エンジンはスレッドセーフではありません。
- 分断された旧リーダーは新しい任期を知るまでリーダー状態に留まりますが、過半数なしでは新しいログをコミットできません。
- `K8sMain` は `:8081` で `/readyz`、`/healthz`、`/metrics` を返します。`/metrics` は `klestra_ready`、
  `klestra_leader`、`klestra_term`、`klestra_commit_index`、`klestra_snapshot_index`、`klestra_log_entries`、
  `klestra_committed_commands`、`klestra_peer_connected{peer}` の gauge です。
  `k8s/klestra-podmonitor.yaml` と `k8s/klestra-alerts.yaml` が Prometheus（`release: prometheus-helm`）に
  スクレイプと、リーダー不在・複数リーダー・任期の多発のアラートを登録します。
  `k8s/klestra-sts.yaml` は `topologySpreadConstraints` で 3 Pod を別ノードに分散し、
  `k8s/klestra-pdb.yaml` がドレインなどの自主的な停止を同時 1 Pod（`minAvailable: 2`）に制限します。
  readiness は、フォロワー／Observer では
  リーダーのハートビートを最近（5 秒以内に）受けていること、リーダーでは投票者の過半数から最近応答があることです。
  リーダー不在や分断されたノードは Pod の NotReady として見えるようになります（4 ノード以上の投票者構成では、
  過半数を失ったリーダーに繋がるフォロワーはローカルには判別できません）。
- 線形化可能な読み取りや、クライアント要求の重複排除は提供しません。

テストでは自動選挙、単一投票者、PreVote、重複投票、選挙再試行、ログ鮮度、ハートビート、
古い任期・遅延応答、ネットワーク分断後の再選出とログ修復、Observer、JSON 往復、
状態の保存と復元、ログ圧縮とスナップショットによる修復を検証します。`RaftSafetyTest` は分断、メッセージの喪失と
重複、再起動、強制圧縮をランダムに注入し、「1 つの任期にリーダーは 1 台」「コミット済みコマンド列は不変」を毎ステップ確認し、
最後に全ノードがコミット済みの列へ追いつくことを確かめます。
