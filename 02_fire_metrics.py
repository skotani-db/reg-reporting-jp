# Databricks notebook source
# MAGIC %md
# MAGIC # パイプライン監視
# MAGIC 前のノートブックでは、規制レポートの送信に使用される生データの取り込み、クリーニング、処理方法を説明しました。高品質なデータをシルバーテーブルに保存し、無効レコードを検疫テーブルに保存しました。データ品質メトリクスはジョブインターフェースから確認できますが、ここでは組織がプログラムでこれらのメトリクスを運用データストアに取り込む方法を示します。

# COMMAND ----------

# MAGIC %run ./config/configure_notebook

# COMMAND ----------

# MAGIC %md
# MAGIC ## メトリクスの抽出
# MAGIC 前のノートブックで報告したように、Delta Live Table は特定のパイプラインパスに対して実行されます。実際のデータが `./tables` ディレクトリ（外部テーブル）以下に Delta ファイルとして保存されるのに加え、Delta Live Tables は操作メトリクスを `./system/events` に保存します。以下のセクションでは、先に設定したビジネス・技術的期待値に対応するデータ品質メトリクスを抽出する方法を示します。

# COMMAND ----------

entity = config['fire']['entity']
pipeline_dir = config['fire']['pipeline']['dir']
df = spark.read.format("delta").load(f'{pipeline_dir}/system/events')
display(df)

# COMMAND ----------

# MAGIC %md
# MAGIC このテーブルには JSON レコードとしてネストされた要素が含まれており、シンプルなユーザー定義関数で容易に抽出できます。便宜上、pandas データフレームを入力として受け取り、定義されたスキーマの pandas データフレームを返す `applyInPandas` パターンを使用してロジックをプレーン Python でラップしています。

# COMMAND ----------

from utils.dlt_utils import *
df = df.withColumn('entity', F.lit(entity))
display(df.transform(extract_metrics))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 運用データストア
# MAGIC 操作メトリクスは Delta フォーマットで保存されるため、Delta の機能を活用してバッチとストリーミングの両方として動作し、デルタ増分（新しいメトリクス）のみを消費できます。各エンティティに対して、Structured Streaming API と [Trigger Once](https://databricks.com/blog/2017/05/22/running-streaming-jobs-day-10x-cost-savings.html) 機能を使用して最後のチェックポイント以降の最新メトリクスを処理します。例えば日次で実行した場合、このジョブは直近1日分のメトリクスのみを処理し、新たに取得したメトリクスを運用データストアに追記します。

# COMMAND ----------

db_catalog = config['delta']['db']['catalog']
db_name = config['delta']['db']['name']

input_stream = spark \
    .readStream \
    .format('delta') \
    .load('{}/system/events'.format(pipeline_dir)) \

output_stream = input_stream.transform(extract_metrics)

output_stream \
  .writeStream \
  .trigger(once=True) \
  .format('delta') \
  .option('checkpointLocation', '{}/ods_chk'.format(pipeline_dir)) \
  .table('{}.{}.{}'.format(db_catalog, db_name, config['delta']['db']['metrics']))

# COMMAND ----------

display(
  spark
    .read
    .table('{}.{}.{}'.format(db_catalog, db_name, config['delta']['db']['metrics']))
    .groupBy(F.to_date(F.col('timestamp')).alias('date'))
    .agg(F.sum('passed').alias('passed'), F.sum('failed').alias('failed'))
)

# COMMAND ----------

# MAGIC %md
# MAGIC 全メトリクスが運用ストアに一元化されることで、アナリストはリアルタイムのデータ品質に関するシンプルなダッシュボードやより複雑なアラートの仕組みを構築できます。Delta Lake が操作メトリクスの完全な透明性を確保し、実際の規制データの不変性と組み合わせることで、組織は完全な規制コンプライアンスに必要な量と品質の両方を満たす特定のバージョンに容易にタイムトラベルできます。

# COMMAND ----------

from delta.tables import *
deltaTable = DeltaTable.forPath(spark, '{}/tables/silver'.format(pipeline_dir))
display(deltaTable.history())

# COMMAND ----------

# MAGIC %md
# MAGIC # レポートの送信
# MAGIC 
# MAGIC 品質と量の両面で完全な信頼性を確保した上で、金融機関は [Delta Sharing](https://databricks.com/blog/2021/05/26/introducing-delta-sharing-an-open-protocol-for-secure-data-sharing.html) を使用して規制当局と安全に情報を交換できます。高品質かつ不変の担保データのスライスを選択し、Delta の `cloneAtVersion` 機能（タイムトラベル）を使用して外部向け分散ファイルストレージにコピーを作成します。

# COMMAND ----------

import numpy as np
latest_version = int(deltaTable.history().select('version').toPandas().version.max())

# COMMAND ----------

delta_sharing_path = f'{pipeline_dir}/tables/{entity}'
deltaTable.cloneAtVersion(latest_version, delta_sharing_path, isShallow=True, replace=True)

# COMMAND ----------

_ = sql("CREATE TABLE IF NOT EXISTS {}.{}.{} USING DELTA LOCATION '{}'".format(
  db_catalog, db_name, entity, delta_sharing_path
))

# COMMAND ----------

display(sql("SELECT * FROM {}.{}.{}".format(db_catalog, db_name, entity)))

# COMMAND ----------

# MAGIC %md
# MAGIC 以下に、規制当局にデータへのアクセスを許可するためのサンプルワークフローを示します（以下はデモ用であり、Delta Sharing が有効な環境でのみ動作します）。`SHARE` を作成し、特定バージョンの担保エンティティテーブルを追加しながら、Unity Catalogue で厳格なアクセス制御と詳細な監査ログを維持します。

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC _ = sql('CREATE SHARE regulatory_reports')
# MAGIC _ = sql('ALTER SHARE regulatory_reports ADD TABLE {}'.format(f'{db_catalog}.{db_name}.{entity}'))
# MAGIC _ = sql('CREATE RECIPIENT regulatory_body')
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC データを共有したい受信者を登録できます。このアクティベーションリンクを使用することで、規制当局は Delta Share サーバーへの固有トークンを含む接続プロファイル（`.share` ファイル）をダウンロードし、安全かつ透明な方法で基盤データにアクセスできるようになります。
# MAGIC 
# MAGIC <img src="https://d1r5llqwmkrl74.cloudfront.net/notebooks/reg_reporting/images/delta_share_activation.png" width=800>

# COMMAND ----------

# MAGIC %md
# MAGIC 最後に、規制当局に `regulatory_reports` 共有へのアクセスを許可します。この時点で、権限を付与されたすべてのユーザーは、インメモリの pandas から分散データフレーム、または BI/MI ツールを通じて直接、好みのツールを使用して基盤データにアクセスできます。Delta Sharing の詳細については、[製品ページ](https://delta.io/sharing/) をご覧いただき、Databricks 担当者にお問い合わせください。

# COMMAND ----------

# MAGIC %md
# MAGIC ## まとめ
# MAGIC 一連のノートブックと Delta Live Table ジョブを通じて、規制コンプライアンスワークロードに対するレイクハウスアーキテクチャの利点を実証しました。具体的には、共通データモデル（FIRE）と柔軟なオーケストレーションエンジン（Delta Live Tables）を組み合わせることで、規制パイプラインの一貫性・完全性・適時性を確保するという組織のニーズに応えました。Delta Sharing 機能により、金融機関がオープンプロトコルを使用して不変のレポートを規制当局と共有することで、完全な透明性をもたらす方法を最終的に示しました。
