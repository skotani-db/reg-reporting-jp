# Databricks notebook source
# MAGIC %pip install dbl-waterbear==0.1.1

# COMMAND ----------

try:
  # 処理対象の FIRE エンティティ名
  fire_entity = spark.conf.get("fire.entity")
except:
  raise Exception("[fire.entity] をジョブ設定として指定してください")
  
try:
  # 新しいデータファイルの受信先ディレクトリ
  fire_event_dir = spark.conf.get("fire.events.dir")
except:
  raise Exception("[fire.events.dir] をジョブ設定として指定してください")
  
try:
  # FIRE データモデルの格納先ディレクトリ
  fire_model = spark.conf.get("fire.model.dir")
except:
  raise Exception("[fire.model.dir] をジョブ設定として指定してください")

# COMMAND ----------

# MAGIC %md
# MAGIC 処理対象エンティティ名および新規の生ファイルが着信する分散ファイルストレージのディレクトリを取得します。これらのパラメータは、上記スクリーンショットのようにジョブ設定を通じて Delta Live Table ノートブックに渡されます。

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.functions import udf
import dlt

# COMMAND ----------

# MAGIC %md
# MAGIC ## スキーマ適用
# MAGIC レコードが「構造化されているように見える」場合（例：JSON ファイル）でも、スキーマを強制することは単なるベストプラクティスに留まりません。エンタープライズ環境、特に規制コンプライアンスの分野では、欠損フィールドが期待どおりに扱われ、予期しないフィールドが破棄され、データ型が完全に評価される（例：日付は文字列ではなく日付オブジェクトとして扱われる）ことを保証します。FIRE PySpark モジュールを使用して、特定の FIRE エンティティ（例：担保）を処理するために必要な Spark スキーマを取得し、生レコードのストリームに適用します。このプロセスをデータスキーマ化と呼びます。

# COMMAND ----------

from waterbear.convertor import JsonSchemaConvertor
fire_schema, fire_constraints = JsonSchemaConvertor(fire_model).convert(fire_entity)

# COMMAND ----------

# MAGIC %md
# MAGIC 最初のステップは、Spark オートローダーを使用して分散ファイルストレージに着信するファイルを取得することです（このフレームワークは Kafka コネクタなど異なるストリームを読み込むよう容易に拡張できます）。継続モードでは、ファイルは着信する都度 `max_files` 件ずつ処理されます。トリガーモードでは、前回の実行以降の新規ファイルのみが処理されます。Delta Live Tables を使用することで、デルタ増分の実行と処理を保証し、次に処理すべきデータを把握するための複雑なチェックポイント機構を組織が維持する必要をなくします。Delta Live Tables は未処理のレコードを先入れ先出し方式でシームレスに処理します。

# COMMAND ----------

@dlt.create_table()
def bronze():
  return (
    spark
      .readStream
      .format('json')
      .schema(fire_schema)
      .load(f'{fire_event_dir}/{fire_entity}')
  )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 期待値（Expectations）
# MAGIC スキーマを適用することと、その制約を強制することは別物です。FIRE エンティティのスキーマ定義から、フィールドが必須かどうかを検出できます。列挙型オブジェクトが与えられた場合、その値の一貫性を確認します（例：国コード）。スキーマ自体から導出される技術的制約に加え、FIRE モデルは `minimum`、`maximum`、`maxItems` などの JSON パラメータを用いてビジネス上の期待値も報告します。これらの技術的・ビジネス的制約はすべて FIRE モデルからプログラムで取得され、一連の SQL 式として解釈されます。

# COMMAND ----------

# MAGIC %md
# MAGIC パイプラインは、スキーマ化されたデータセット（Bronze から読み込み）に対して一連の SQL ルールを評価し、`expect_all_or_drop` パターンによって期待値に違反するレコードを破棄し、データ品質をリアルタイムで報告します（`expect_all` や `expect_all_or_fail` を使用してレコードにフラグを立てるかパイプライン全体を失敗させることも可能です）。Silver レイヤーに着信する前に破棄されたレコード数を常に明確に把握できます。

# COMMAND ----------

@dlt.create_table()
@dlt.expect_all_or_drop(fire_constraints)
def silver():
  return dlt.read_stream("bronze")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 無効レコード
# MAGIC この例では、送信される規制データの品質を 100% 保証するために、無効レコードと有効レコードを明示的に分離することを選択しました。しかし、完全なコンプライアンス（品質と量の両方）を確保するために、無効レコードを検査・再処理が可能な検疫テーブルにリダイレクトする必要があります。

# COMMAND ----------

@udf('array<string>')
def violations(xs, ys):
    return [ys[i] for i, x in enumerate(xs) if not x]
  
constraints_expr = F.array([F.expr(x) for x in fire_constraints.values()])
constraints_name = F.array([F.lit(x) for x in fire_constraints.keys()])

# COMMAND ----------

# MAGIC %md
# MAGIC シンプルなユーザー定義関数を使用して、失敗した SQL 式の名前を含む追加フィールドを元のテーブルに加えます。フィルタリングされた出力は検疫テーブルに送信されるため、検疫テーブルとシルバーテーブルの和集合がブロンズレイヤーからの期待レコード数と一致します。

# COMMAND ----------

@dlt.create_table()
def quarantine():
  return (
      dlt
        .read_stream("bronze")
        .withColumn("_fire", violations(constraints_expr, constraints_name)) \
        .filter(F.size("_fire") > 0)
  )

# COMMAND ----------

# MAGIC %md
# MAGIC ## まとめ
# MAGIC パイプラインはブロンズ、シルバー、検疫の間で調整され、新しいレコードが到着する中で規制レポートの送信・検証における信頼性を確保します。下記のスクリーンショットに示すように、リスクアナリストはリアルタイムで処理されるレコード数を完全に把握できます。この例では、担保エンティティが正確に 92.2% 完全であることを確認しています（残りの 8% は検疫で処理されます）。

# COMMAND ----------

# MAGIC %md
# MAGIC 次のセクションでは、新しい規制データが送信されるたびに Delta Live Tables のメトリクスをリアルタイムで消費するシンプルな運用データストアの作成方法を説明します。最後に、Delta Sharing 機能を使用して金融機関と規制当局の間で交換されるレポートの完全性を確保する方法を示します。
