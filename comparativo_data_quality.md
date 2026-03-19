# Comparativo Profissional: Deequ, Griffin, Great Expectations, Pandera

## 1. Visão Geral dos Frameworks de Data Quality

| Framework             | Linguagem Nativa | Principal Uso                | Escalabilidade | Facilidade | Suporte Streaming | Dashboard | Melhor Para |
|-----------------------|------------------|------------------------------|---------------|------------|-------------------|-----------|-------------|
| **Deequ**             | Scala/Java       | Validação Big Data/Spark     | Alta          | Médio      | Não               | Não       | Spark, ETL, Data Lake |
| **Griffin**           | Scala/Java       | Monitoramento centralizado   | Alta          | Difícil    | Sim               | Sim       | Governança, monitoramento |
| **Great Expectations**| Python           | Validação, profiling, docs   | Médio         | Fácil      | Não               | Sim       | ETL em Python, pipelines |
| **Pandera**           | Python           | Teste/schema pandas/ML       | Baixa         | Muito fácil| Não               | Não       | Data Science, notebooks |

---

## 2. Resumindo

- **Deequ:** Ideal para pipelines ETL em Spark/Java/Scala. Checks integrados ao código.
- **Griffin:** Monitoramento contínuo e dashboards em arquitetura empresarial, streaming suportado.
- **Great Expectations:** Flexible, fácil a integrar com Python, validação/extensão/relatórios automáticos.
- **Pandera:** Leve para DataFrames em Python, ideal para testes em notebooks e workflows ML.

### Decisão

- **Python puro:** Great Expectations ou Pandera.
- **Big Data/Spark:** Deequ.
- **Governança/monitoramento centralizado:** Griffin.

---

## 3. Exemplos de Código

### Deequ (Scala + Spark)
```scala
import com.amazon.deequ.VerificationSuite
import com.amazon.deequ.checks.{Check, CheckLevel}
import org.apache.spark.sql.SparkSession

val spark = SparkSession.builder()
  .appName("Deequ Tests")
  .master("local[*]")
  .getOrCreate()

import spark.implicits._
val produtos = Seq(
  ("p001", "Vinho Merlot", 89.90,  "vinho"),
  ("p002", "Vinho Pinot",  120.0,  "vinho"),
  ("p003", null,           -10.0,  "vinho"),
  ("p001", "Duplicado",    50.0,   "invalido")
).toDF("id", "nome", "preco", "categoria")

val resultado = VerificationSuite()
  .onData(produtos)
  .addCheck(
    Check(CheckLevel.Error, "Validacao Produtos")
      .isComplete("id")
      .isUnique("id")
      .isComplete("nome")
      .isPositive("preco")
      .isContainedIn("categoria", Array("vinho", "cerveja", "destilado"))
  )
  .run()

println(s"Status: ${resultado.status}")
resultado.checkResults.foreach { case (check, result) =>
  println(s"  ${check.description}: ${result.status}")
}
spark.stop()
```

### Griffin (Scala + Spark)

```scala
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

val spark = SparkSession.builder()
  .appName("Griffin Quality Metrics")
  .master("local[*]")
  .getOrCreate()
import spark.implicits._
val produtos = Seq(
  ("p001", "Vinho Merlot", 89.90,  "vinho"),
  ("p002", "Vinho Pinot",  120.0,  "vinho"),
  ("p003", null,           -10.0,  "vinho"),
  ("p001", "Duplicado",    50.0,   "invalido")
).toDF("id", "nome", "preco", "categoria")
produtos.createOrReplaceTempView("produtos")

// Completeness
spark.sql("""
  SELECT 'completeness_nome' AS metrica,
    ROUND(COUNT(nome) / COUNT(*) * 100, 2) AS valor_pct
  FROM produtos
""").show()
// Accuracy
spark.sql("""
  SELECT 'accuracy_preco' AS metrica,
    ROUND(SUM(CASE WHEN preco > 0 THEN 1 ELSE 0 END)
/ COUNT(*) * 100, 2) AS valor_pct
  FROM produtos
""").show()
// Uniqueness
spark.sql("""
  SELECT 'uniqueness_id' AS metrica,
    ROUND(COUNT(DISTINCT id) / COUNT(*) * 100, 2) AS valor_pct
  FROM produtos
""").show()
spark.stop()
```

### Great Expectations (Python)

```python
import great_expectations as ge
import pandas as pd

df = pd.DataFrame({
    "id":        ["p001", "p002", "p003", "p001"],
    "nome":      ["Vinho Merlot", "Vinho Pinot", None, "Duplicado"],
    "preco":     [89.90, 120.0, -10.0, 50.0],
    "categoria": ["vinho", "vinho", "vinho", "invalido"]
})

ge_df = ge.from_pandas(df)
ge_df.expect_column_values_to_not_be_null("id")
ge_df.expect_column_values_to_be_unique("id")
ge_df.expect_column_values_to_not_be_null("nome")
ge_df.expect_column_values_to_be_between("preco", min_value=0)
ge_df.expect_column_values_to_be_in_set(
    "categoria",
    ["vinho", "cerveja", "destilado"]
)
resultado = ge_df.validate()
print(f"✅ Sucesso: {resultado['success']}")
```

### Pandera (Python)

```python
import pandera as pa
from pandera import Column, DataFrameSchema, Check
import pandas as pd

schema = DataFrameSchema({
    "id": Column(
        str,
        checks=[
            Check.not_null(),
            Check(lambda s: s.is_unique, error="ID deve ser único")
        ]
    ),
    "nome": Column(str, nullable=False),
    "preco": Column(float, checks=Check.greater_than(0), nullable=False),
    "categoria": Column(str, checks=Check.isin(["vinho", "cerveja", "destilado"]), nullable=False)
})

df = pd.DataFrame({
    "id":        ["p001", "p002", "p003", "p004"],
    "nome":      ["Vinho Merlot", "Vinho Pinot", "Vinho Malbec", "Vinho Rose"],
    "preco":     [89.90, 120.0, 150.0, 75.0],
    "categoria": ["vinho", "vinho", "vinho", "vinho"]
})

try:
    df_valid = schema.validate(df, lazy=True)
    print("✅ Todos os checks passaram!")
except pa.errors.SchemaErrors as erros:
    print("❌ Erros encontrados na validação:")
    print(erros.failure_cases)
```

---

## 4. Definição de Suporte a Streaming

> **Suporte a streaming** significa que o framework pode validar dados assim que eles *chegam*, em tempo real ou quase, não apenas em lotes prontos (batch).  
> Isso é usado para monitorar fluxos contínuos (Kafka, sensores IoT, logs, dados de transações etc).

- **Batch:** Validação em conjuntos de dados prontos.
- **Streaming:** Validação contínua, à medida que os dados chegam.

---

## 5. Recomendações Profissionais Simples

- **Python puro, fácil e flexível?** → Great Expectations ou Pandera.
- **Pipelines Spark/Big Data, checks embutidos?** → Deequ.
- **Monitoramento governança, dashboards, vários fluxos?** → Griffin.

---

## Referências

- [Data Quality Frameworks Comparison - nurbolsakenov.com](https://nurbolsakenov.com/data-quality-frameworks-comparison/)
- [Great Expectations vs Deequ vs Soda: Data Quality Testing Tools ...](https://branchboston.com/great-expectations-vs-deequ-vs-soda-data-quality-testing-tools-compared/)
- [3 Open Source Data Quality Tools You Can't Ignore (Compared ... - Telmai](https://www.telm.ai/blog/open-source-data-quality-tools/)
- [Data Quality Testing Frameworks Comparison - Dev3lop](https://dev3lop.com/data-quality-testing-frameworks-comparison/)
- [Great Expectations, Soda, Deequ, and dbt Tests | Datasumi](https://en.datasumi.com/great-expectations-soda-deequ-and-dbt-tests)
