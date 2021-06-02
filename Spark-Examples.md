Here’s how to append two columns with constant values to the DataFrame using select:

`actual = df.select(["*", lit("val1").alias("col1"), lit("val2").alias("col2")])`
`actual.show()`

+------+--------+----+----+
|  city| country|col1|col2|
+------+--------+----+----+
|  cali|colombia|val1|val2|
|london|      uk|val1|val2|
+------+--------+----+----+

The * selects all of the existing DataFrame columns and the other columns are appended. This design pattern is how select can append columns to a DataFrame, just like withColumn.