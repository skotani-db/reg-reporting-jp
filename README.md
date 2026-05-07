<img src=https://raw.githubusercontent.com/databricks-industry-solutions/.github/main/profile/solacc_logo.png width="600px">

[![DBR](https://img.shields.io/badge/DBR-10.4-red?logo=databricks&style=for-the-badge)](https://docs.databricks.com/release-notes/runtime/10.4.html)
[![CLOUD](https://img.shields.io/badge/CLOUD-ALL-blue?logo=googlecloud&style=for-the-badge)](https://databricks.com/try-databricks)
[![POC](https://img.shields.io/badge/POC-5_days-green?style=for-the-badge)](https://databricks.com/try-databricks)


*今日の相互接続された世界では、リスク管理と規制コンプライアンスの維持はますます複雑でコストのかかる取り組みとなっています。
2008年の世界金融危機以降、規制変更は500%増加し、それに伴い規制コストも上昇しています。
コンプライアンス違反やSLA違反に伴う罰金（2019年のAML関連で銀行は史上最高額の100億ドルの罰金を科された）を考えると、
データが不完全であっても報告処理を進めなければなりません。一方、データ品質の低さも「不十分な管理」として「罰則」の対象となります。
その結果、多くの金融機関はデータ品質の低さと厳格なSLAの間で常に葛藤し、データの信頼性とデータの適時性のバランスを取ることを余儀なくされています。
このソリューションアクセラレーターでは、[Delta Live Tables](https://databricks.com/product/delta-live-tables) が規制データのリアルタイムでの取得・処理を保証して規制当局のSLAに対応する方法と、
[Delta Sharing](https://databricks.com/blog/2021/05/26/introducing-delta-sharing-an-open-protocol-for-secure-data-sharing.html) と組み合わせることで、
送信される規制データへのリアルタイムの信頼性をアナリストに提供する方法を実証します。
一連のノートブックと基礎となるコードを通じて、規制データの標準化されたデータモデルと Delta Lake の柔軟性を組み合わせることで、
金融規制システム間のデータ送信・取得・計算において**信頼性**と**適時性**の両方を保証するメリットを実証します。*


___
<antoine.amend@databricks.com>

___

<img src=https://raw.githubusercontent.com/databricks-industry-solutions/reg-reporting/main/images/reference_architecture.png width=800>

___

&copy; 2022 Databricks, Inc. All rights reserved. The source in this notebook is provided subject to the Databricks License [https://databricks.com/db-license-source].  All included or referenced third party libraries are subject to the licenses set forth below.

| library                                | description             | license    | source                                              |
|----------------------------------------|-------------------------|------------|-----------------------------------------------------|
| FIRE                                   | 規制データモデル         | Apache v2  | https://github.com/SuadeLabs/fire                   |
| waterbear                              | データモデルライブラリ   | Databricks | https://github.com/databrickslabs/waterbear          |
| PyYAML                                 | YAMLファイル読み込み     | MIT        | https://github.com/yaml/pyyaml                      |

## 使い方
このアクセラレーターを実行するには、このリポジトリを Databricks ワークスペースにクローンしてください。Databricks ウェブサイトで現在公開されているバージョンのノートブックを実行する場合は `web-sync` ブランチに切り替えてください。`RUNME` ノートブックを DBR 11.0 以降のランタイムを実行している任意のクラスターにアタッチし、Run-All でノートブックを実行します。アクセラレーターパイプラインを記述するマルチステップジョブが作成され、リンクが表示されます。マルチステップジョブを実行して、パイプラインがどのように動作するかを確認してください。ジョブ設定は RUNME ノートブック内に JSON 形式で記述されています。アクセラレーターの実行に伴うコストはユーザーの責任となります。
