# Databricks notebook source
# MAGIC %md
# MAGIC 
# MAGIC <img src=https://d1r5llqwmkrl74.cloudfront.net/notebooks/fs-lakehouse-logo.png width="600px">
# MAGIC 
# MAGIC [![DBR](https://img.shields.io/badge/DBR-10.4-red?logo=databricks&style=for-the-badge)](https://docs.databricks.com/release-notes/runtime/10.4.html)
# MAGIC [![CLOUD](https://img.shields.io/badge/CLOUD-ALL-blue?logo=googlecloud&style=for-the-badge)](https://databricks.com/try-databricks)
# MAGIC [![POC](https://img.shields.io/badge/POC-5_days-green?style=for-the-badge)](https://databricks.com/try-databricks)
# MAGIC 
# MAGIC 
# MAGIC *今日の相互接続された世界では、リスク管理と規制コンプライアンスの維持はますます複雑でコストのかかる取り組みとなっています。
# MAGIC 2008年の世界金融危機以降、規制変更は500%増加し、それに伴い規制コストも上昇しています。
# MAGIC コンプライアンス違反やSLA違反に伴う罰金（2019年のAML関連で銀行は史上最高額の100億ドルの罰金を科された）を考えると、
# MAGIC データが不完全であっても報告処理を進めなければなりません。一方、データ品質の低さも「不十分な管理」として「罰則」の対象となります。
# MAGIC その結果、多くの金融機関はデータ品質の低さと厳格なSLAの間で常に葛藤し、データの信頼性とデータの適時性のバランスを取ることを余儀なくされています。
# MAGIC このソリューションアクセラレーターでは、[Delta Live Tables](https://databricks.com/product/delta-live-tables) が規制データのリアルタイムでの取得・処理を保証して規制当局のSLAに対応する方法と、
# MAGIC [Delta Sharing](https://databricks.com/blog/2021/05/26/introducing-delta-sharing-an-open-protocol-for-secure-data-sharing.html) と組み合わせることで、
# MAGIC 送信される規制データへのリアルタイムの信頼性をアナリストに提供する方法を実証します。
# MAGIC 一連のノートブックと基礎となるコードを通じて、規制データの標準化されたデータモデルと Delta Lake の柔軟性を組み合わせることで、
# MAGIC 金融規制システム間のデータ送信・取得・計算において**信頼性**と**適時性**の両方を保証するメリットを実証します。*
# MAGIC 
# MAGIC 
# MAGIC ___
# MAGIC <antoine.amend@databricks.com>

# COMMAND ----------

# MAGIC %md
# MAGIC <img src=https://raw.githubusercontent.com/databricks-industry-solutions/reg-reporting/main/images/reference_architecture.png width=800>

# COMMAND ----------

# MAGIC %md
# MAGIC ## FIRE データモデル
# MAGIC
# MAGIC 金融規制データ標準（FIRE）は、金融分野の規制システム間でのきめ細かいデータ伝送のための共通仕様を定義しています。規制データとは、規制上の申告・要件・計算の基礎となるデータを指し、政策・監視・監督目的に使用されます。[FIRE データ標準](https://suade.org/fire/)は、Horizon 2020 資金プログラムを通じて欧州委員会、Open Data Institute、Open Data Incubator によって支援されています。このソリューションの一部として、FIRE データモデルを Apache Spark™ の処理パイプラインに変換できる PySpark モジュールを提供しています。

# COMMAND ----------

# MAGIC %md
# MAGIC ### 環境の初期化
# MAGIC このソリューションでは、まず Suade Labs の [GitHub](https://github.com/SuadeLabs/fire) から FIRE データモデルをダウンロードし、Delta Live Tables 用のサンプルデータセットを生成する必要があります。以下の設定は、Spark 設定コンテキストを通じて Delta Live Table に渡されます。

# COMMAND ----------

# MAGIC %run ./config/configure_notebook

# COMMAND ----------

generate_data()

# COMMAND ----------

# MAGIC %md
# MAGIC &copy; 2022 Databricks, Inc. All rights reserved. The source in this notebook is provided subject to the Databricks License [https://databricks.com/db-license-source].  All included or referenced third party libraries are subject to the licenses set forth below.
# MAGIC 
# MAGIC | library                                | description             | license    | source                                              |
# MAGIC |----------------------------------------|-------------------------|------------|-----------------------------------------------------|
# MAGIC | FIRE                                   | 規制データモデル         | Apache v2  | https://github.com/SuadeLabs/fire                   |
# MAGIC | waterbear                              | データモデルライブラリ   | Databricks | https://github.com/databrickslabs/waterbear          |
# MAGIC | PyYAML                                 | YAMLファイル読み込み     | MIT        | https://github.com/yaml/pyyaml                      |
