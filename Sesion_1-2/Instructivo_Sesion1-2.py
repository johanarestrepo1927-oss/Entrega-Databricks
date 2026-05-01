# Databricks notebook source
# MAGIC %md
# MAGIC # 1 Creacion del Entorno

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 1.1 Jerarquía y definiciones
# MAGIC ---
# MAGIC
# MAGIC **Resumen jerárquico**
# MAGIC
# MAGIC
# MAGIC **Metastore → Catálogo → Esquema → (Tabla / Vista / Función / Modelo)**
# MAGIC
# MAGIC
# MAGIC - **Metastore**: la “biblioteca” central de metadatos. Describe **qué** objetos existen (tablas, vistas, funciones, modelos), **dónde** están y **con qué propiedades**.  
# MAGIC - **Catálogo**: contenedor de **esquemas**. Suele separar dominios (p. ej., `finance`, `hr`) o **entornos** (`dev`, `test`, `prod`).  
# MAGIC - **Esquema**: contenedor dentro del catálogo. Suele mapear capas funcionales (p. ej., `bronze`, `silver`, `gold`) o subdominios.  
# MAGIC   - **Tabla**: estructura con **columnas tipadas** y **filas**. Puede ser *managed* (gestionada por Databricks) o *external* (ruta externa).  
# MAGIC   - **Vista**: consulta guardada que proyecta o filtra datos. Útil para **seguridad a nivel de fila o columna**.  
# MAGIC   - **Función**: lógica reusable (SQL/UDF) gobernada por UC.  
# MAGIC   - **Modelo**: artefacto de ML registrado y gobernado por UC.
# MAGIC
# MAGIC <img src="https://github.com/databricks-demos/dbdemos-resources/blob/main/images/product/uc/uc-base-1.png?raw=true" style="float: right" width="800px"/> 
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1.2 Creamos nuestra esturctura dentro de Unity Catalog
# MAGIC ---
# MAGIC
# MAGIC
# MAGIC 💻 Run the following code in Databricks:

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS sesion1;
# MAGIC CREATE SCHEMA IF NOT EXISTS sesion1.data COMMENT 'This is customer catalog';
# MAGIC CREATE VOLUME IF NOT EXISTS sesion1.data.landing;
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1.3 Incorporacion de Datos a un Volumen
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1.3.1 Subir CSV manualmente
# MAGIC
# MAGIC Hemos creado previamente el volumen ``landing``. A continuacion cargaremos un csv disponible en nuestro repositorio github XXX
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC #### 1.3.1.1 Descarga el fichero csv a tu maquina
# MAGIC
# MAGIC Dirígete al repositorio de GitHub:  
# MAGIC **https://github.com/regarcia-magister/EAM-ETL-IA/tree/main/sesion%201-2/data**
# MAGIC
# MAGIC Desde allí, descarga el archivo **`data_demo.csv`** ubicado en la carpeta correspondiente.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC #### 1.3.1.2 Dirigite en el menu izquierdo de databricks a catalogo
# MAGIC
# MAGIC Haz click en el tercer icono del menu
# MAGIC
# MAGIC <img src="https://raw.githubusercontent.com/jmartinezceste/Databricks_master/main/photos/subir_datos_step1.png" width="400px"/>
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC #### 1.3.1.3 Navega a traves del catalago y esquema correspondiente
# MAGIC - Navega a través del **Catálogo** y el **Esquema** correspondientes y accede al volumen:  
# MAGIC   **`sesion1  >>  data  >>  landing`**
# MAGIC
# MAGIC - Una vez dentro del volumen, en la esquina superior derecha, haz clic en el botón  
# MAGIC   **“Upload to this Volume”**
# MAGIC
# MAGIC Desde ahí podrás seleccionar y cargar el archivo `data_demo.csv` previamente descargado.
# MAGIC
# MAGIC
# MAGIC <img src="https://raw.githubusercontent.com/jmartinezceste/Databricks_master/main/photos/subir_datos_volumen_step2.png" width="1600px"/>

# COMMAND ----------

# MAGIC %md
# MAGIC #### 1.3.1.4 Arrastra o sube el archivo csv
# MAGIC
# MAGIC Ahora arrastra el fichero ``data_demo`` o cargalo en el ``volumen landing`` que hemos seleccionado
# MAGIC
# MAGIC * 
# MAGIC
# MAGIC
# MAGIC
# MAGIC <img src="https://raw.githubusercontent.com/jmartinezceste/Databricks_master/main/photos/subir_datos_volumen_step3.png" width="1000px"/>

# COMMAND ----------

# MAGIC %md
# MAGIC #### 1.3.1.5 Subir CSV programaticamente
# MAGIC
# MAGIC Tambien es posible subir el csv desde nuestro github al volumen de manera programática

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC %sh
# MAGIC curl -L https://raw.githubusercontent.com/regarcia-magister/EAM-ETL-IA/refs/heads/main/sesion%201-2/data/nutrients_csvfile.csv -o /Volumes/sesion1/data/landing/nutrients_csvfile.csv
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC #### 1.3.1.6 Result
# MAGIC Si vuelves a navegar dentro de la sección **Catalog** hasta nuestro volumen:  
# MAGIC **`sesion1  >>  data  >>  landing`**
# MAGIC
# MAGIC Una vez realizadas ambas cargas (por curl y por subida manual), deberías visualizar **dos archivos** dentro del volumen, confirmando que los datos están correctamente disponibles para su uso en los notebooks o workflows posteriores.
# MAGIC
# MAGIC
# MAGIC <img src="https://raw.githubusercontent.com/jmartinezceste/Databricks_master/main/photos/sesion1_uploadcsv1.png" width="1600px"/>
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1.3.2 Subir desde un BD

# COMMAND ----------

# MAGIC %md
# MAGIC La lectura de datos desde bases de datos (BD) es fundamental cuando los datos se encuentran almacenados en sistemas transaccionales o relacionales, como MySQL, SQL Server, PostgreSQL, entre otros. En entornos de Big Data, es común extraer datos de estas fuentes para integrarlos en un Data Lake o procesarlos con Spark. La conexión suele realizarse mediante JDBC, permitiendo ejecutar consultas SQL y cargar los resultados como DataFrames. Es importante considerar la seguridad, el rendimiento y la gestión de credenciales al conectar con bases de datos externas.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1.4 Crear una Tabla
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC En Databricks, las tablas se gestionan de forma centralizada a través de **Unity Catalog**, que actúa como la capa de **gobernanza, seguridad y metadatos** de la plataforma.  
# MAGIC Esto significa que, de forma habitual, las tablas no “viven” en un notebook concreto, sino que se almacenan en un **catálogo y un esquema (schema)** bien definidos.
# MAGIC
# MAGIC La estructura lógica es siempre:
# MAGIC
# MAGIC `catalog.schema.table`
# MAGIC
# MAGIC En los ejemplos del curso, trabajaremos siempre dentro de un **schema disponible en Unity Catalog**, para que las tablas:
# MAGIC - Sean reutilizables
# MAGIC - Puedan ser consultadas desde distintos notebooks
# MAGIC - Tengan control de accesos y trazabilidad

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```%sql
# MAGIC CREATE OR REPLACE TABLE sesion1.data.tabla_simple (
# MAGIC   id INT,
# MAGIC   letra STRING,
# MAGIC   valor DOUBLE
# MAGIC );
# MAGIC
# MAGIC INSERT INTO sesion1.data.tabla_simple VALUES
# MAGIC   (1, 'A', 10.5),
# MAGIC   (2, 'B', 20.0),
# MAGIC   (3, 'C', 30.75);
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC Visualiza la tabla
# MAGIC
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ```%sql
# MAGIC Select * from sesion1.data.tabla_simple;
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1.5 Crear una Vista
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC Una **vista** en el entorno de Databricks es una **representación virtual de los datos**, basada en una consulta SQL.  
# MAGIC No almacena datos físicamente: **solo guarda la definición de la consulta**.
# MAGIC
# MAGIC Esto implica que:
# MAGIC - Cada vez que se consulta la vista, se ejecuta su SQL subyacente
# MAGIC - Los datos siempre se leen desde las tablas origen
# MAGIC - No ocupa espacio adicional relevante en almacenamiento
# MAGIC
# MAGIC Las vistas se registran también en **Unity Catalog**, por lo que:
# MAGIC - Siguen el esquema `catalog.schema.view`
# MAGIC - Están sujetas a permisos y control de accesos
# MAGIC - Pueden usarse para exponer datos de forma controlada
# MAGIC
# MAGIC ##### Usos habituales de las vistas
# MAGIC - Simplificar consultas complejas
# MAGIC - Exponer solo determinadas columnas
# MAGIC - Aplicar filtros de filas (por ejemplo, por región)
# MAGIC - Preparar datos para analistas sin modificar tablas base
# MAGIC - Implementar capas de seguridad lógica
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```sql
# MAGIC CREATE OR REPLACE VIEW sesion1.data.vw_tabla_simple AS
# MAGIC SELECT
# MAGIC   id,
# MAGIC   letra
# MAGIC FROM demo.tabla_simple
# MAGIC WHERE valor > 15;
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC Visualiza la vista
# MAGIC
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```
# MAGIC select * from sesion1.data.vw_tabla_simple
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1.6 Crear una función
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC Una **función** en Databricks es un **objeto reutilizable** que encapsula lógica para ser utilizada desde SQL.  
# MAGIC Sirve para aplicar transformaciones, reglas de negocio o lógica de seguridad de forma **centralizada y consistente**.
# MAGIC
# MAGIC Las funciones:
# MAGIC - Se registran en **Unity Catalog**
# MAGIC - Forman parte del metastore, igual que tablas y vistas
# MAGIC - Se referencian como `catalog.schema.function`
# MAGIC
# MAGIC
# MAGIC ##### ¿Para qué nos sirven las funciones?
# MAGIC
# MAGIC Las funciones se usan principalmente para:
# MAGIC - Reutilizar lógica sin duplicar SQL
# MAGIC - Aplicar reglas de negocio de forma consistente
# MAGIC - Implementar **enmascarado de datos**
# MAGIC - Aplicar filtros de filas según el usuario
# MAGIC - Simplificar consultas complejas
# MAGIC
# MAGIC Son clave en arquitecturas gobernadas porque desacoplan:
# MAGIC - **La lógica** (función)
# MAGIC - **Los datos** (tablas)
# MAGIC - **El acceso** (permisos)
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Ejemplo

# COMMAND ----------

# MAGIC %md
# MAGIC Creamos un schema para almacenar funciones de seguridad

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```%sql
# MAGIC create schema if not exists sesion1.security;
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC Creamos la función y la almacenamos a ese schema

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```
# MAGIC %sql
# MAGIC CREATE OR REPLACE FUNCTION sesion1.security.fn_mayor_que_10(x DOUBLE)
# MAGIC RETURNS BOOLEAN
# MAGIC RETURN x > 12;
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC Ahora podemos aplicar la función fácilmente y utilizarla cuando queramos

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```
# MAGIC SELECT *
# MAGIC FROM sesion1.data.tabla_simple
# MAGIC WHERE sesion1.security.fn_mayor_que_10(valor);
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1.7 Creacion de DataFrame
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC DataFrame ->
# MAGIC
# MAGIC Es una estructura de datos distribuida y tabular que Spark crea al leer el archivo CSV desde el almacenamiento.
# MAGIC Contiene filas y columnas con tipos de datos detectados automáticamente y permite aplicar transformaciones y consultas sobre los datos de forma paralela y optimizada en el cluster.

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC path_data_demo = "/Volumes/sesion1/data/landing/data_demo.csv"
# MAGIC df = spark.read.csv(
# MAGIC     path=path_data_demo,
# MAGIC     header=True,     
# MAGIC     inferSchema=True
# MAGIC )
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1.7.1 Visualizar Data Frame

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC display(df)
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC # 2 Delta Tables
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2.1 ¿Qué es Delta Lake?
# MAGIC
# MAGIC Delta Lake no es un formato de archivo, sino una capa de gestión sobre los archivos Parquet que aporta fiabilidad, gobernanza y rendimiento a los Data Lakes. Se construye sobre Apache Spark pero puede integrarse con otros motores como Databricks SQL, Presto o Hive.
# MAGIC
# MAGIC Al incorporar un Transaction Log (_delta_log) en formato JSON y Parquet, Delta Lake lleva un control de cada cambio en los datos (ADD, REMOVE, UPDATE), permitiendo:
# MAGIC
# MAGIC * **Time Travel**: consultar versiones anteriores de los datos (por fecha o número de versión).
# MAGIC * **Versionado automático**: cada operación genera una nueva versión de la tabla.
# MAGIC * **Schema Enforcement y Schema Evolution**: impide escribir datos con un esquema no válido, y permite evolucionarlo cuando se autoriza.
# MAGIC * **Optimización del storage**: mediante operaciones como OPTIMIZE (bin-packing), Z-Ordering y VACUUM para eliminar archivos obsoletos.
# MAGIC * **Soporte para operaciones MERGE, UPDATE y DELETE**, propias de bases de datos transaccionales, pero aplicadas sobre archivos de tipo Data Lake.
# MAGIC * **Data Quality Integration**: permite definir y monitorizar expectativas de calidad directamente desde Delta Live Tables o Lakehouse Monitoring.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2.2 Tabla Delta

# COMMAND ----------

# MAGIC %md
# MAGIC #### 📦 ¿Qué es una *Tabla Delta*? (explicado según la imagen)
# MAGIC
# MAGIC Una **tabla Delta** es una carpeta dentro del Data Lake que contiene **dos componentes principales**:
# MAGIC
# MAGIC 🗂️ 1. Archivos de datos (formato Parquet): 
# MAGIC
# MAGIC > - Son los archivos donde realmente **se almacenan los datos de la tabla**.En la imagen se ven organizados por **particiones estilo Hive** (opcional). 
# MAGIC > - Cada archivo `.parquet` contiene filas de datos.  
# MAGIC > - Los Parquet almacenan datos, pero **por sí solos no ofrecen control de versiones ni transacciones**.
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC 2. Transaction Log (`_delta_log`)
# MAGIC Es una carpeta que contiene el **historial completo de cambios** realizados sobre la tabla.
# MAGIC
# MAGIC
# MAGIC > - Cada archivo JSON representa una **versión** de la tabla (V0, V1, V2…).
# MAGIC > - Describe qué archivos Parquet se **añaden, eliminan o modifican**.
# MAGIC > - Los archivos `.checkpoint.parquet` consolidan versiones y optimizan lectura.
# MAGIC > - El **transaction log es lo que convierte archivos simples en una tabla transaccional**, con soporte ACID, `UPDATE`, `MERGE`, y *Time Travel*.
# MAGIC
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC <img src="https://raw.githubusercontent.com/jmartinezceste/Databricks_master/main/photos/Deltalake_logs_view.png" width="600px"/>

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ### 🧠 Definición visual final
# MAGIC
# MAGIC > Una **tabla Delta** es una carpeta con:
# MAGIC > - 📄 **Archivos Parquet** → almacenan los datos.
# MAGIC > - 📂 **_delta_log** → almacena el historial de transacciones y versiones.
# MAGIC >
# MAGIC > Gracias a `_delta_log`, la tabla tiene capacidades como  
# MAGIC > **ACID, versionado, Time Travel, DELETE, UPDATE, MERGE**, y calidad de datos.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2.3 Guardar una Tabla Delta 

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.3.0 Subir csv al volumen

# COMMAND ----------

# MAGIC %md
# MAGIC Realizamos una carga de datos automatica a nuestro volumen desde el repositorio

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC %sh
# MAGIC curl -L https://raw.githubusercontent.com/regarcia-magister/EAM-ETL-IA/refs/heads/main/sesion%201-2/data/ventas_2025.csv -o /Volumes/sesion1/data/landing/ventas.csv
# MAGIC
# MAGIC
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.3.1 Crear el DataFrame

# COMMAND ----------

# MAGIC %md
# MAGIC en este caso vamos a definir por nosotros mismos el schema. definir el schema nos permite...
# MAGIC
# MAGIC Definir manualmente el esquema nos aporta:
# MAGIC
# MAGIC - **Precisión**: controlamos el tipo correcto de cada columna.
# MAGIC - **Rendimiento**: evitamos que Spark tenga que inferir los tipos.
# MAGIC - **Calidad**: si un dato no cumple el tipo, Spark lo marca como nulo.
# MAGIC - **Consistencia**: mantiene una estructura estable y fiable para las siguientes fases.
# MAGIC
# MAGIC *Pero no siempre lo definimos igual.*  
# MAGIC En una fase **Bronze (landing)** puede interesar cargar **todas las columnas tal como vienen**, sin imponer restricciones, para conservar los datos originales.  
# MAGIC En fases **Silver/Gold**, sí aplicamos un esquema más estricto para garantizar calidad y gobernanza.
# MAGIC
# MAGIC En resumen: definir el schema es una decisión estratégica según la **fase del pipeline** y el **nivel de control** que buscamos.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
# MAGIC
# MAGIC base_path = "dbfs:/Volumes/sesion1/data/landing/"
# MAGIC
# MAGIC # Definir el esquema manualmente
# MAGIC schema = StructType([
# MAGIC     # Nombre, Tipo de dato, Requerido
# MAGIC     StructField("id", StringType(), True),
# MAGIC     StructField("fecha", StringType(), True),
# MAGIC     StructField("producto", StringType(), True),
# MAGIC     StructField("cantidad", IntegerType(), True),
# MAGIC     StructField("precio", DoubleType(), True)
# MAGIC ])
# MAGIC
# MAGIC df_csv = spark.read.csv(
# MAGIC     path=base_path+"ventas.csv",
# MAGIC     header=True,
# MAGIC     schema=schema,
# MAGIC     sep=","
# MAGIC )
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.3.2 Creamos la Tabla Delta

# COMMAND ----------

# MAGIC %md
# MAGIC Crear una tabla en Databricks implica **registrar un objeto dentro de Unity Catalog**, donde se almacena su definición, esquema, permisos y metadatos.  
# MAGIC Cuando esta tabla está basada en Delta Lake, hablamos de una **tabla Delta**, que ofrece capacidades avanzadas para la gestión de datos, además de ser fácilmente consultable mediante SQL, Python, R o APIs.
# MAGIC
# MAGIC
# MAGIC #####  Concepto clave: ¿Una tabla Delta es una tabla “física”?
# MAGIC No exactamente. Las tablas Delta **no son tablas físicas tradicionales**, sino una **representación lógica (metadatos)** de un conjunto de archivos **Parquet** y **logs de transacciones** que Databricks gestiona internamente.
# MAGIC
# MAGIC Esto significa que:
# MAGIC
# MAGIC ✔️ La tabla es **una vista estructurada** sobre los datos almacenados en el sistema de archivos (Parquet).  
# MAGIC ✔️ Su comportamiento se define mediante los **logs de transacciones (_delta_log_)**, que registran cada operación (INSERT, UPDATE, DELETE, MERGE, etc.).  
# MAGIC ✔️ Incluso si se elimina el objeto “tabla” desde el catálogo, los datos subyacentes (Parquet + logs) **siguen existiendo a menos que se borren explícitamente**.
# MAGIC
# MAGIC
# MAGIC ##### Beneficios de Delta Lake
# MAGIC Las tablas Delta aportan funcionalidades clave en entornos de datos modernos:
# MAGIC
# MAGIC | Característica | Descripción |
# MAGIC |----------------|-------------|
# MAGIC | **ACID Transactions** | Garantizan integridad y consistencia, incluso con múltiples usuarios o procesos simultáneos. |
# MAGIC | **Time Travel** | Permite consultar versiones anteriores de la tabla (auditorías, recuperación, debugging). |
# MAGIC | **Schema Enforcement & Evolution** | Control de integridad del esquema y actualización controlada de columnas. |
# MAGIC | **Optimización y mantenimiento** | Soporta `OPTIMIZE`, `VACUUM`, compaction y Z-ORDER. |
# MAGIC | **Alto rendimiento** | Lecturas y escrituras optimizadas para análisis a gran escala (data lakehouse). |
# MAGIC
# MAGIC
# MAGIC 💡 *En resumen*:  
# MAGIC Una tabla Delta es una **abstracción inteligente** sobre archivos Parquet, administrada mediante un **log transaccional**, lo que habilita funcionalidades avanzadas como recuperación, auditoría, optimización y gobernanza —sin dejar de comportarse como una tabla SQL tradicional.
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC df_csv.write.format("delta").mode("overwrite").saveAsTable("sesion1.data.productos")
# MAGIC
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC Una vez ejecutado ese código, habremos creado nuestra **primera tabla gestionada por Unity Catalog**, registrada dentro del **catálogo y esquema seleccionados**.
# MAGIC
# MAGIC Esto significa que la tabla:
# MAGIC
# MAGIC - Queda **oficialmente registrada** en el catálogo, con nombre, estructura y metadatos.
# MAGIC - Es **accesible mediante SQL, Python, R o interfaces visuales** como Data Explorer.
# MAGIC - Puede beneficiarse de las funcionalidades de gobernanza: **permisos, lineage, auditoría, etiquetas, calidad y versionado**.
# MAGIC - Pasa a formar parte del **Data Lakehouse**, con gestión centralizada de seguridad e integridad.
# MAGIC
# MAGIC
# MAGIC 💡 *A partir de este momento, esta tabla deja de ser simplemente un conjunto de archivos en almacenamiento y se convierte en un activo gobernado, consultable y trazable dentro de Databricks.*
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC <img src="https://raw.githubusercontent.com/jmartinezceste/Databricks_master/main/photos/sesion1_createable.png" width="600px"/>

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2.4 Leer Tabla Delta

# COMMAND ----------

# MAGIC %md
# MAGIC #### 2.4.1 Consulta SQL sobre una tabla Delta:
# MAGIC
# MAGIC Puedes consultar una tabla Delta registrada en el catálogo usando SQL estándar.
# MAGIC
# MAGIC Esto te permite aprovechar toda la potencia del lenguaje SQL para filtrar, agrupar, unir y analizar los datos almacenados en formato Delta. Es especialmente útil para usuarios que prefieren trabajar con SQL o para integraciones con herramientas de BI.
# MAGIC
# MAGIC Diferencias y ventajas:
# MAGIC
# MAGIC * Consultar por SQL es ideal para análisis exploratorio, dashboards y colaboración entre equipos.
# MAGIC * Leer con Spark DataFrame es más flexible para procesamiento avanzado, machine learning y automatización.
# MAGIC * Ambas formas aprovechan las ventajas de Delta Lake: transacciones ACID, versionado, rendimiento y escalabilidad.

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC %sql
# MAGIC SELECT * FROM sesion1.data.productos;
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC #### 2.4.2  Lectura de una tabla Delta con DF de Spark: 
# MAGIC
# MAGIC También puedes leer una tabla Delta directamente desde Spark usando el API de DataFrame. 
# MAGIC
# MAGIC * Esto es útil cuando necesitas manipular los datos con Python, realizar transformaciones complejas, aplicar lógica de negocio o integrarlo en pipelines de procesamiento.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC df_delta = spark.read.table("sesion1.data.productos")
# MAGIC
# MAGIC df_delta.show()
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2.5 Modificar una Tabla

# COMMAND ----------

# MAGIC %md
# MAGIC #### 2.5.1 Insert

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC %SQL
# MAGIC -- INSERT: añadir un nuevo registro
# MAGIC INSERT INTO sesion1.data.productos (id, fecha, producto, cantidad, precio)
# MAGIC VALUES ('A001', '2025-11-25', 'Torre E-138', 3, 120000.50);
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC #### 2.5.2 Update

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC %sql
# MAGIC -- UPDATE (modify): modificar un registro existente
# MAGIC UPDATE sesion1.data.productos
# MAGIC SET cantidad = 5,
# MAGIC     precio   = 119000.00
# MAGIC WHERE id = '1';
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC #### 2.5.3 Delete

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC %sql
# MAGIC -- DELETE: eliminar un registro
# MAGIC DELETE FROM sesion1.data.productos
# MAGIC WHERE id = 'A001';
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC #### 2.5.4 Merge

# COMMAND ----------

# MAGIC %md
# MAGIC En este bloque de código se muestra cómo realizar un "merge" (también conocido como upsert) sobre una tabla Delta:
# MAGIC
# MAGIC Se crea un DataFrame con nuevos datos o datos actualizados.
# MAGIC Luego, se utiliza el método merge de la API de Delta Lake para comparar los datos existentes en la tabla (target) con los nuevos datos (source) usando una condición de emparejamiento (en este caso, el campo id).
# MAGIC Si el id ya existe en la tabla, se actualizan todos los campos de ese registro (whenMatchedUpdateAll).
# MAGIC Si el id no existe, se inserta el nuevo registro (whenNotMatchedInsertAll).

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC from delta.tables import DeltaTable
# MAGIC
# MAGIC delta_table = DeltaTable.forName(spark, "sesion1.data.productos")  
# MAGIC
# MAGIC # Nuevos datos a insertar/actualizar
# MAGIC columns = ["id", "fecha", "producto", "cantidad", "precio"]
# MAGIC
# MAGIC nuevos_datos = [(3, "2025-05-24", "Monitor", 1, 179.99), (4, "2025-05-24", "Impresora", 2, 89.99)]
# MAGIC df_updates = spark.createDataFrame(nuevos_datos, columns)
# MAGIC
# MAGIC
# MAGIC delta_table.alias("target").merge(
# MAGIC     df_updates.alias("source"),
# MAGIC     "target.id = source.id") \
# MAGIC   .whenMatchedUpdateAll() \
# MAGIC   .whenNotMatchedInsertAll() \
# MAGIC   .execute()
# MAGIC   ```

# COMMAND ----------

# MAGIC %md
# MAGIC Este tipo de operación es fundamental en escenarios de integración incremental de datos, donde periódicamente llegan nuevos registros o actualizaciones y queremos mantener la tabla Delta siempre actualizada y sin duplicados.
# MAGIC
# MAGIC Ventajas de usar merge en Delta Lake:
# MAGIC
# MAGIC * Permite mantener la integridad y consistencia de los datos.
# MAGIC * Facilita la implementación de pipelines de datos incrementales.
# MAGIC * Aprovecha las transacciones ACID de Delta Lake, evitando problemas de concurrencia o corrupción de datos.
# MAGIC * Es mucho más eficiente y sencillo que realizar operaciones manuales de actualización e inserción por separado.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2.6 Time Travel

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC El Time Travel en Delta Lake es una funcionalidad que permite consultar versiones anteriores de una tabla Delta. Cada vez que se realiza una operación de escritura (insert, update, delete, merge), Delta Lake crea una nueva versión de la tabla, manteniendo el historial de cambios.
# MAGIC
# MAGIC **¿Para qué sirve el Time Travel?**
# MAGIC - Recuperar datos borrados o modificados accidentalmente.
# MAGIC - Auditar cambios y analizar cómo han evolucionado los datos a lo largo del tiempo.
# MAGIC - Comparar el estado de la tabla en diferentes momentos.
# MAGIC - Reproducir experimentos o análisis sobre datos históricos.
# MAGIC
# MAGIC **¿Cómo se usa?**
# MAGIC Puedes acceder a una versión anterior de la tabla especificando el número de versión (`versionAsOf`) o una marca de tiempo (`timestampAsOf`) al leer los datos:
# MAGIC
# MAGIC **Ventajas:**
# MAGIC - No necesitas mantener copias manuales de los datos para auditoría o recuperación.
# MAGIC - Todas las operaciones de Time Travel son transaccionales y consistentes.
# MAGIC - Facilita la trazabilidad y el cumplimiento normativo en entornos empresariales.
# MAGIC
# MAGIC
# MAGIC
# MAGIC **Tiempo de retención por defecto:**  **30 días**
# MAGIC
# MAGIC - Delta Lake conserva el histórico de versiones (transaction log) durante 30 días.  
# MAGIC - Dentro de ese periodo, **Time Travel está disponible** para consultar versiones pasadas.
# MAGIC
# MAGIC > Aclaración: esos 30 días no respondend a copias de los datos sino de la tabla de Time travel que informa de las modificaciones
# MAGIC
# MAGIC
# MAGIC **Importante sobre VACUUM**
# MAGIC
# MAGIC Si se ejecuta VACUUM con un tiempo menor a 30 dias. Se eliminan todas las versiones antiguas inmediatamente y se pierde la capacidad de Time Travel, aunque no hayan pasado los 30 días. Delta exige por defecto mínimo 168 horas (7 días) de retención.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.6.1 Ver el historial de versiones de la tabla (DESCRIBE HISTORY)
# MAGIC
# MAGIC Esto te muestra todas las versiones, fechas, operaciones (INSERT, UPDATE, DELETE, MERGE…), usuario, notebook, etc.

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC %sql
# MAGIC DESCRIBE HISTORY sesion1.data.productos;
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.6.2 Consultar una versión anterior (Time Travel por versión)
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC %sql
# MAGIC SELECT * FROM sesion1.data.productos VERSION AS OF 1;
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.6.3 Consultar por TimeStamp

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ```python
# MAGIC %sql
# MAGIC SELECT * FROM sesion1.data.productos TIMESTAMP AS OF '2025-11-25T10:30:00';
# MAGIC
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.6.4 Restaurar la version anterior
# MAGIC
# MAGIC * Puedes restaurar datos desde otra versión.
# MAGIC * Puedes crear una tabla nueva a partir de una versión antigua:

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ```python
# MAGIC %sql
# MAGIC CREATE TABLE sesion1.data.productos_v3
# MAGIC AS SELECT * FROM sesion1.data.productos VERSION AS OF 3;
# MAGIC
# MAGIC
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC # 3 Introducción a PySpark

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.0 Preparación entorno

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```%sql
# MAGIC create catalog if not exists sesion1;
# MAGIC create schema if not exists sesion1.sparkintro;
# MAGIC create volume if not exists sesion1.sparkintro.landing;
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.1 Almacenar datos en el volumen

# COMMAND ----------

# MAGIC %md
# MAGIC Traemos del Github la información al volumen

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```
# MAGIC %sh
# MAGIC curl -L https://raw.githubusercontent.com/regarcia-magister/EAM-ETL-IA/refs/heads/main/sesion%201-2/data/spark_intro.csv -o /Volumes/sesion1/sparkintro/landing/spark_intro.csv
# MAGIC
# MAGIC %sh
# MAGIC curl -L https://raw.githubusercontent.com/regarcia-magister/EAM-ETL-IA/refs/heads/main/sesion%201-2/data/dim_spark_intro.csv -o /Volumes/sesion1/sparkintro/landing/dim_spark_intro.csv
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.2 Crear el DF

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```
# MAGIC from pyspark.sql import functions as F
# MAGIC
# MAGIC # Read CSV from volume as a Spark DataFrame
# MAGIC sales_df = (
# MAGIC     spark.read
# MAGIC     .option("header", True)
# MAGIC     .option("inferSchema", True)  # Let Spark infer column types for now
# MAGIC     .csv("/Volumes/sesion1/sparkintro/landing/spark_intro.csv")
# MAGIC )
# MAGIC
# MAGIC display(sales_df)
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.3 Select(): elegir columnas

# COMMAND ----------

# MAGIC %md
# MAGIC `select()` sirve para **proyectar** columnas, es decir:
# MAGIC - elegir solo aquellas columnas que nos interesan
# MAGIC - crear nuevas columnas calculadas (junto con `withColumn`)
# MAGIC
# MAGIC Ideas importantes:
# MAGIC - Es una **narrow transformation**: cada partición puede ejecutar el `select` sin
# MAGIC   necesidad de hablar con otras particiones.
# MAGIC - Es barata y muy común en pipelines reales.
# MAGIC
# MAGIC Se parece mucho al `SELECT columna1, columna2 FROM tabla` de SQL.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```
# MAGIC # Select a subset of columns
# MAGIC sales_simple_df = sales_df.select("order_id", "order_date", "country", "units_sold")
# MAGIC display(sales_simple_df)
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.4 filter() / where(): filtrar filas
# MAGIC
# MAGIC `filter()` (o su alias `where()`) nos permite quedarnos solo con las filas que cumplen
# MAGIC una condición lógica.
# MAGIC
# MAGIC Ejemplos:
# MAGIC - ventas solo de un país
# MAGIC - pedidos con más de X unidades
# MAGIC
# MAGIC Características:
# MAGIC - También es una **narrow transformation**.
# MAGIC - Cada partición decide, con sus propias filas, qué se queda y qué se descarta.
# MAGIC - Spark puede aplicar técnicas como *predicate pushdown* para optimizar la lectura.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```
# MAGIC # Filter sales only for Spain
# MAGIC spain_sales_df = sales_df.filter(F.col("country") == "Spain")
# MAGIC display(spain_sales_df)
# MAGIC
# MAGIC # Filter sales with more than 3 units sold
# MAGIC big_orders_df = sales_df.filter(F.col("units_sold") > 3)
# MAGIC display(big_orders_df)
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.5 withColumn(): crear o transformar columnas
# MAGIC
# MAGIC `withColumn()` se usa para:
# MAGIC - crear columnas nuevas a partir de otras
# MAGIC - transformar valores de columnas existentes
# MAGIC
# MAGIC En Spark los DataFrames son **inmutables**:
# MAGIC - no modificamos el DataFrame original
# MAGIC - siempre devolvemos un DataFrame nuevo con los cambios
# MAGIC
# MAGIC Esto permite:
# MAGIC - razonar mejor sobre los pipelines
# MAGIC - que Spark reordene y optimice las operaciones internamente.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```
# MAGIC from pyspark.sql import functions as
# MAGIC
# MAGIC # Create a new column with total sales amount
# MAGIC sales_with_total_df = sales_df.withColumn(
# MAGIC     "total_sales",
# MAGIC     F.col("units_sold") * F.col("unit_price")  # Simple numeric expression
# MAGIC )
# MAGIC
# MAGIC display(sales_with_total_df)
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.6 groupBy().agg(): agregaciones
# MAGIC
# MAGIC `groupBy().agg()` nos permite:
# MAGIC - agrupar filas por una o varias columnas (por ejemplo, país)
# MAGIC - calcular métricas resumidas (suma, media, máximo, mínimo, etc.)
# MAGIC
# MAGIC Esta es una de las operaciones **más importantes** en Spark porque suele:
# MAGIC - requerir **reorganizar los datos entre nodos** del cluster
# MAGIC - implicar un **shuffle** (movimiento de datos muy costoso)
# MAGIC
# MAGIC Si un alumno entiende que:
# MAGIC > "agrupar implica juntar datos que pueden estar en máquinas distintas"
# MAGIC
# MAGIC entonces tiene el modelo mental correcto de por qué ciertos pasos de Spark son caros.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```
# MAGIC # Aggregate total units and total sales by country
# MAGIC sales_country_df = (
# MAGIC     sales_with_total_df
# MAGIC     .groupBy("country")
# MAGIC     .agg(
# MAGIC         F.sum("units_sold").alias("total_units"),
# MAGIC         F.sum("total_sales").alias("total_sales_amount")
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC display(sales_country_df)
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.7 orderBy(): ordenar datos
# MAGIC
# MAGIC `orderBy()` sirve para ordenar las filas según una o varias columnas.
# MAGIC
# MAGIC Problema:
# MAGIC - Ordenar "globalmente" en un sistema distribuido suele requerir:
# MAGIC   - reunir datos
# MAGIC   - redistribuirlos
# MAGIC   - y coordinar el orden final
# MAGIC
# MAGIC Esto normalmente implica otro **shuffle**, y puede ser muy costoso en grandes volúmenes.
# MAGIC
# MAGIC Por eso, en pipelines reales:
# MAGIC - hay que usar `orderBy()` solo cuando aporte valor
# MAGIC - y evitar ordenar datasets gigantes si no es necesario.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```
# MAGIC # Order countries by total sales amount (descending)
# MAGIC sorted_sales_country_df = sales_country_df.orderBy(F.col("total_sales_amount").desc())
# MAGIC display(sorted_sales_country_df)
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.8 join(): combinar datos de distintas tablas
# MAGIC
# MAGIC En la práctica, casi siempre trabajamos con **varias tablas**:
# MAGIC - una tabla de hechos (ventas, transacciones, etc.)
# MAGIC - tablas de dimensiones (productos, clientes, países...)
# MAGIC
# MAGIC `join()` nos permite cruzar estas tablas:
# MAGIC - por claves comunes (ej: `product`)
# MAGIC
# MAGIC Conceptos importantes:
# MAGIC - Muchos joins implican **shuffle**, porque hay que alinear filas que pueden estar
# MAGIC   en nodos diferentes.
# MAGIC - Spark ofrece optimizaciones como el **broadcast join** cuando una de las tablas
# MAGIC   es suficientemente pequeña para enviarla a todos los nodos.
# MAGIC
# MAGIC Entender bien los joins es clave para que Spark no "se arrastre".
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```
# MAGIC # Read product dimension from volume
# MAGIC product_dim_df = (
# MAGIC     spark.read
# MAGIC     .option("header", True)
# MAGIC     .option("inferSchema", True)
# MAGIC     .csv("/Volumes/sesion1/data/landing/product_dim.csv")
# MAGIC )
# MAGIC
# MAGIC display(product_dim_df)
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ```
# MAGIC # Join sales with product dimension on 'product'
# MAGIC sales_enriched_df = (
# MAGIC     sales_with_total_df.alias("s")
# MAGIC     .join(
# MAGIC         product_dim_df.alias("p"),
# MAGIC         on="product",   # Join key
# MAGIC         how="left"     # Keep all sales even if some product has no dimension row
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC display(sales_enriched_df)
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.9 write(): guardar el resultado
# MAGIC
# MAGIC Un pipeline de datos útil no se queda solo en la pantalla:
# MAGIC - debe **guardar** los resultados para que puedan ser reutilizados:
# MAGIC   - por otros notebooks
# MAGIC   - por herramientas de BI
# MAGIC   - por servicios o modelos
# MAGIC
# MAGIC En Spark usamos la API `write` para:
# MAGIC - escribir en distintos formatos (parquet, delta, csv, etc.)
# MAGIC - salvar en tablas gestionadas por el catálogo
# MAGIC
# MAGIC Recordatorio:
# MAGIC > Sin `write`, muchas veces solo estamos "jugando" con los datos.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```
# MAGIC # Save aggregated sales by country as a managed Delta table
# MAGIC (
# MAGIC     sorted_sales_country_df
# MAGIC     .write
# MAGIC     .mode("overwrite")          # Overwrite existing table if it exists
# MAGIC     .saveAsTable("sesion1.sparkintro.sales_by_country")
# MAGIC )
# MAGIC
# MAGIC # Check that we can read it back as a table
# MAGIC result_df = spark.table("sesion1.sparkintro.sales_by_country")
# MAGIC display(result_df)
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC # 4 Analisis Exploratorio con Spark

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## 4.1 Dimension, Tipos de Datos y primeras filas 
# MAGIC
# MAGIC - **Dimensiones**: Indican la cantidad de observaciones y variables.
# MAGIC - **Tipos de datos**: Es importante verificar que los tipos de datos sean los esperados (por ejemplo, numéricos para variables cuantitativas).
# MAGIC - **Primeras filas**: Visualizar las primeras filas ayuda a entender la estructura y contenido de los datos.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC # Número de filas y columnas
# MAGIC print(f"Dimensiones del DataFrame: {df.count()} filas, {len(df.columns)} columnas")
# MAGIC
# MAGIC # Tipos de datos
# MAGIC df.printSchema()
# MAGIC
# MAGIC # Mostrar las primeras filas
# MAGIC df.show(5)
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4.2 Verificacion de Nulos

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC from pyspark.sql.functions import isnan, when, count, col
# MAGIC
# MAGIC display(
# MAGIC     df.select([
# MAGIC     count(
# MAGIC         when(
# MAGIC             isnan(c), c
# MAGIC         )
# MAGIC     ).alias(c) for c in df.columns])
# MAGIC )
# MAGIC
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC 📌 Importa funciones de PySpark:
# MAGIC
# MAGIC isnan() → Detecta valores NaN (Not a Number).
# MAGIC
# MAGIC when(condición, valor) → Crea una expresión condicional (similar a IF).
# MAGIC
# MAGIC count() → Cuenta valores no nulos.
# MAGIC
# MAGIC col() → Representa una columna.
# MAGIC
# MAGIC 📌 En resumen:
# MAGIC El count() cuenta cuántas veces hay NaN en esa columna, porque when() sólo devuelve algo cuando el valor es NaN.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4.3 Info Estadistica 
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ### 4.3.1 Metodo Describe
# MAGIC
# MAGIC El método describe() proporciona estadísticas básicas como el conteo, media, desviación estándar, mínimo y máximo para cada columna numérica del DataFrame.

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC
# MAGIC df.describe().show()
# MAGIC
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4.3.2 Metodo Summary

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ```python
# MAGIC display(df.summary())
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4.3.3 Matriz de Correlacion

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC La **matriz de correlación** nos permite analizar la relación entre variables numéricas, mostrando qué columnas están más relacionadas entre sí (por ejemplo, si al aumentar *precio* también aumenta *cantidad*).
# MAGIC
# MAGIC En Spark no podemos calcular la correlación directamente sobre varias columnas; primero debemos **unir todas las columnas numéricas en un único vector** usando `VectorAssembler`.  
# MAGIC Luego, utilizamos la clase `Correlation` de Spark ML para calcular la **correlación de Pearson** de forma distribuida.
# MAGIC
# MAGIC Finalmente, convertimos el resultado a Pandas para **visualizar la matriz como un mapa de calor (heatmap)**, ya que Spark no tiene herramientas de visualización nativas.
# MAGIC
# MAGIC Este enfoque combina:
# MAGIC ✔️ **Cálculo distribuido con Spark** (rápido y escalable)  
# MAGIC ✔️ **Visualización local con Python** (pandas / seaborn)  
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC from pyspark.ml.feature import VectorAssembler
# MAGIC from pyspark.ml.stat import Correlation
# MAGIC import pandas as pd
# MAGIC import numpy as np
# MAGIC import matplotlib.pyplot as plt
# MAGIC import seaborn as sns
# MAGIC
# MAGIC # 1. Seleccionar columnas numéricas de Spark
# MAGIC numeric_cols = [c for c, t in df.dtypes if t in ("int", "bigint", "double", "float", "decimal")]
# MAGIC
# MAGIC # 2. Crear columna vectorial para Spark ML
# MAGIC assembler = VectorAssembler(
# MAGIC     inputCols=numeric_cols,
# MAGIC     outputCol="features"
# MAGIC )
# MAGIC df_vector = assembler.transform(df).select("features")
# MAGIC
# MAGIC # 3. Calcular la matriz de correlación (Pearson) con Spark
# MAGIC corr_matrix_row = Correlation.corr(df_vector, "features", "pearson").head()
# MAGIC corr_matrix = corr_matrix_row[0].toArray()  # DenseMatrix -> NumPy array
# MAGIC
# MAGIC # 4. Pasar la matriz a Pandas para visualizar
# MAGIC corr_df = pd.DataFrame(corr_matrix, index=numeric_cols, columns=numeric_cols)
# MAGIC
# MAGIC # 5. Dibujar el heatmap (igual que antes)
# MAGIC pd.set_option('display.max_columns', None)
# MAGIC
# MAGIC plt.figure(figsize=(10, 8))
# MAGIC mask_heatmap = np.triu(np.ones_like(corr_df, dtype=bool))
# MAGIC sns.heatmap(
# MAGIC     data=corr_df,
# MAGIC     annot=True,
# MAGIC     linewidth=3,
# MAGIC     cmap='Blues',
# MAGIC     mask=mask_heatmap
# MAGIC )
# MAGIC plt.show()
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4.3.4 Conteo de Outliers sobre la columna "time on market"

# COMMAND ----------

# MAGIC %md
# MAGIC Un outlier (o valor atípico) es un punto de datos que se desvía significativamente del resto de las observaciones en un conjunto de datos. Estos valores pueden surgir por errores de medición, variaciones naturales o eventos poco comunes. Detectar y tratar los outliers es crucial, ya que pueden afectar negativamente la calidad de los modelos predictivos, sesgar estadísticas descriptivas y ocultar patrones importantes.​
# MAGIC
# MAGIC El IQR mide la dispersión entre el primer (Q1) y el tercer cuartil (Q3) de los datos. Este método es robusto frente a distribuciones sesgadas y no requiere suposiciones sobre la forma de los datos

# COMMAND ----------

# MAGIC %md
# MAGIC <img src="https://raw.githubusercontent.com/jmartinezceste/Databricks_master/main/photos/iqr_sta2.png" width="400px"/>

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC from pyspark.sql import functions as F
# MAGIC
# MAGIC # Calcular Q1 y Q3 usando approxQuantile (eficiente en Spark distribuido)
# MAGIC q1, q3 = df.approxQuantile("time_on_market", [0.25, 0.75], 0.05)
# MAGIC
# MAGIC # Calcular IQR
# MAGIC iqr = q3 - q1
# MAGIC
# MAGIC # Definir límites inferior y superior usando la regla clásica
# MAGIC lower_bound = q1 - 1.5 * iqr
# MAGIC upper_bound = q3 + 1.5 * iqr
# MAGIC
# MAGIC # Filtrar los outliers fuera de los límites
# MAGIC outliers = df.filter(
# MAGIC     (F.col("time_on_market") < lower_bound) | 
# MAGIC     (F.col("time_on_market") > upper_bound)
# MAGIC )
# MAGIC
# MAGIC # Mostrar los valores calculados
# MAGIC print(f"Q1: {q1}, Q3: {q3}, IQR: {iqr}")
# MAGIC print(f"Lower bound: {lower_bound}, Upper bound: {upper_bound}")
# MAGIC
# MAGIC # Mostrar los outliers detectados
# MAGIC display(outliers)
# MAGIC
# MAGIC #Conteo de outliers
# MAGIC print(f"Total de outliers detectados: {outliers.count()}")
# MAGIC
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4.3.5 Z-Score

# COMMAND ----------

# MAGIC %md
# MAGIC La puntuación Z indica cuántas desviaciones estándar se aleja un punto de la media. Valores con una Z-score mayor a 3 o menor a -3 suelen considerarse outliers.

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC from pyspark.sql import functions as F
# MAGIC
# MAGIC # Calcular la media y la desviación estándar
# MAGIC mean_stddev = df.select(
# MAGIC     F.mean("time_on_market").alias("mean"),
# MAGIC     F.stddev("time_on_market").alias("stddev")
# MAGIC ).first()
# MAGIC
# MAGIC mean_value = mean_stddev["mean"]
# MAGIC stddev_value = mean_stddev["stddev"]
# MAGIC
# MAGIC # Calcular el Z-score
# MAGIC df_with_zscore = df.withColumn(
# MAGIC     "zscore_time_on_market",
# MAGIC     (F.col("time_on_market") - mean_value) / stddev_value
# MAGIC )
# MAGIC
# MAGIC # Filtrar los outliers
# MAGIC outliers = df_with_zscore.filter(
# MAGIC     (F.abs(F.col("zscore_time_on_market")) > 3)
# MAGIC )
# MAGIC
# MAGIC # Mostrar los outliers
# MAGIC display(outliers)
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC # 5 DButils

# COMMAND ----------

# MAGIC %md
# MAGIC dbutils es una utilidad interna de Databricks que proporciona comandos para interactuar con el entorno de ejecución de notebooks. Es muy útil para tareas como manipular archivos en DBFS, trabajar con secretos, ejecutar notebooks dentro de otros notebooks y más.

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC Se usa principalmente para:
# MAGIC * Manejo de archivos (DBFS, Volumes).  
# MAGIC * Uso de secretos (credenciales, tokens).  
# MAGIC * Ejecutar y encadenar notebooks.  
# MAGIC * Añadir parámetros mediante widgets.  
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5.1 dbutils.fs → File System (DBFS)
# MAGIC
# MAGIC Permite interactuar con el sistema de archivos de Databricks.
# MAGIC
# MAGIC | Comando | Función |
# MAGIC |---------|---------|
# MAGIC | `dbutils.fs.ls(path)` | Listar archivos |
# MAGIC | `dbutils.fs.cp(src, dest)` | Copiar |
# MAGIC | `dbutils.fs.mv(src, dest)` | Mover/Renombrar |
# MAGIC | `dbutils.fs.rm(path, recurse=True)` | Eliminar |
# MAGIC | `dbutils.fs.mkdirs(path)` | Crear carpeta |
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5.2 dbutils.secrets → Gestión de secretos
# MAGIC
# MAGIC Permite acceder a credenciales de forma segura (sin hardcode).
# MAGIC
# MAGIC Los secretos se guardan en:
# MAGIC * Azure Key Vault
# MAGIC * AWS Secrets Manager
# MAGIC * Databricks Secret Scope
# MAGIC
# MAGIC ```python
# MAGIC dbutils.secrets.get(scope="prod", key="mysql_password")
# MAGIC
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5.3 dbutils.notebook → Ejecutar notebooks desde otros
# MAGIC
# MAGIC Para orquestar notebooks (pipelines, ETL, modularización).
# MAGIC
# MAGIC ```python
# MAGIC dbutils.notebook.run("/Shared/Notebook_ETL", 60, {"input_date": "2025-11-25"})
# MAGIC ```
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5.4  dbutils.widgets → Parametrizar notebooks
# MAGIC
# MAGIC Permiten crear **entradas interactivas** (parámetros) para hacer un notebook dinámico y reutilizable.  
# MAGIC Tipos disponibles: 
# MAGIC * text
# MAGIC * dropdown
# MAGIC * combobox
# MAGIC * multiselect
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC | Acción | Comando |
# MAGIC |--------|---------|
# MAGIC | Crear widget | `dbutils.widgets.text(...)` |
# MAGIC | Obtener valor | `dbutils.widgets.get("name")` |
# MAGIC | Obtener todos los valores | `dbutils.widgets.getAll()` |
# MAGIC | Eliminar un widget | `dbutils.widgets.remove("name")` |
# MAGIC | Eliminar todos los widgets | `dbutils.widgets.removeAll()` |
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5.5 Demo con Widgets

# COMMAND ----------

# MAGIC %md
# MAGIC Para poder ver la utilidad de los widgets vamos a utilizar la ya creada tabla de productos. Crearemos distintos widgets para poder hacer consultas mediante estos parametros

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5.5.1 Obtenemos productos unicos
# MAGIC
# MAGIC Vamos a obtener todos los productos distintos y los almacenamos en una lista

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC # Cargar la tabla Delta registrada en el metastore
# MAGIC df = spark.table("sesion1.data.productos")
# MAGIC
# MAGIC # Obtener valores únicos de la columna 'producto'
# MAGIC lista_productos = [row['producto'] for row in df.select("producto").distinct().collect()]
# MAGIC
# MAGIC lista_productos
# MAGIC ```
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5.5.2 Creamos un widget Dropdown

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC dbutils.widgets.dropdown(
# MAGIC     name="producto",
# MAGIC     defaultValue=lista_productos[0],   # First element as default
# MAGIC     choices=lista_productos
# MAGIC )
# MAGIC ```
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5.5.3 Creamos un widget multiselect

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC
# MAGIC dbutils.widgets.multiselect(
# MAGIC   name='month_multiselect',
# MAGIC   defaultValue='1',
# MAGIC   choices=['1', '2', '3', '4','5','6','7','8','9','10','11','12'],
# MAGIC   label='Month of the Year'
# MAGIC )
# MAGIC
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5.5.4 Creamos un widget text para rango minimo de precios

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC dbutils.widgets.text("min_price", "0", "Precio mínimo")
# MAGIC ```
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5.5.5 Consulta con Parametros de Widget

# COMMAND ----------

# MAGIC %md
# MAGIC #### 5.5.5.1 Con PySpark

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC from pyspark.sql.functions import col, avg, month
# MAGIC
# MAGIC
# MAGIC producto_sel = dbutils.widgets.get("producto")          # dropdown
# MAGIC min_price = float(dbutils.widgets.get("min_price"))     # text
# MAGIC
# MAGIC months_str = dbutils.widgets.get("month_multiselect")    # ej: "1,2,3"
# MAGIC months_list = [int(m) for m in months_str.split(",")] if months_str else []
# MAGIC
# MAGIC # 2) Cargar la tabla
# MAGIC df = spark.table("sesion1.data.productos_v3")
# MAGIC
# MAGIC # 3) Aplicar filtros
# MAGIC df_filtrado = (
# MAGIC     df
# MAGIC     .filter(col("producto") == producto_sel)
# MAGIC     .filter(col("precio") >= min_price)
# MAGIC )
# MAGIC if months_list:
# MAGIC     df_filtrado = df_filtrado.filter(month(col("fecha")).isin(months_list))
# MAGIC
# MAGIC
# MAGIC # 4) Calcular precio medio
# MAGIC df_media = df_filtrado.agg(avg("precio").alias("precio_medio"))
# MAGIC
# MAGIC display(df_media)
# MAGIC ```
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC #### 5.5.5.2 Con SQL

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC SELECT 
# MAGIC   AVG(precio) AS precio_medio
# MAGIC FROM 
# MAGIC   sesion1.data.productos_v3
# MAGIC WHERE 
# MAGIC   producto = :producto
# MAGIC   AND precio >= CAST(:min_price AS DOUBLE)
# MAGIC   AND MONTH(fecha) IN (
# MAGIC         SELECT CAST(col AS INT)
# MAGIC         FROM explode(split(:month_multiselect, ','))
# MAGIC       )
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC # 6 Creacion de Dashboard con SQL

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6.1 Visualizaciones rápidas

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en tu nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ```python
# MAGIC SELECT * FROM sesion1.data.productos;
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC En Databricks podemos crear **visualizaciones rápidas directamente desde los notebooks**, lo que permite realizar una **exploración gráfica inicial de los datos de forma sencilla y sin necesidad de código adicional**.
# MAGIC
# MAGIC
# MAGIC ##### Pasos para crear una visualización básica
# MAGIC
# MAGIC 1. Ejecuta una consulta o DataFrame, por ejemplo:
# MAGIC    ```sql
# MAGIC    SELECT * FROM sesion1.data.productos;
# MAGIC    ```
# MAGIC 2. Una vez ejecutado, debajo de la tabla de resultados, haz clic en el botón + y selecciona Visualization.
# MAGIC
# MAGIC 3. Se abrirá el editor de visualización, donde podrás elegir:
# MAGIC
# MAGIC * Tipo de gráfico (barras, líneas, pie, mapa, histogramas…)
# MAGIC * Columnas para los ejes X e Y
# MAGIC * Agrupaciones, agregaciones, filtros y estilos
# MAGIC
# MAGIC 4. Haz clic en Save para añadir la visualización a la celda.
# MAGIC
# MAGIC 💡 Estas visualizaciones son ideales para una exploración inicial (EDA) y permiten entender patrones, distribuciones o posibles anomalías de forma rápida.

# COMMAND ----------

# MAGIC %md
# MAGIC <img src="https://raw.githubusercontent.com/jmartinezceste/Databricks_master/main/photos/sesion1_visualizacion.png" width="600px"/>

# COMMAND ----------

# MAGIC %md
# MAGIC Aparecerá un panel de configuración donde podrás elegir:
# MAGIC
# MAGIC - **Tipo de gráfico** (barras, líneas, dispersión, mapa, pastel, histograma, etc.)
# MAGIC - **Columnas que participarán** en la visualización (eje X, eje Y, agrupación, agregación)
# MAGIC - Opciones adicionales como **filtros, ordenación, leyendas, y agregaciones estadísticas**
# MAGIC
# MAGIC ##### Tarea: crea los siguientes dos gráficos en tu notebook
# MAGIC
# MAGIC
# MAGIC 💡 *Puedes alternar entre los tipos de gráficos desde el mismo panel sin volver a ejecutar la consulta.*
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ###### Grafico 1

# COMMAND ----------

# MAGIC %md
# MAGIC <img src="https://raw.githubusercontent.com/jmartinezceste/Databricks_master/main/photos/sesion1_visualizacion2.png" width="1000px"/>

# COMMAND ----------

# MAGIC %md
# MAGIC ###### Grafico 2

# COMMAND ----------

# MAGIC %md
# MAGIC <img src="https://raw.githubusercontent.com/jmartinezceste/Databricks_master/main/photos/sesion1_visualizacion3.png" width="1000px"/>

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6.2 Creacion de un Dashboard

# COMMAND ----------

# MAGIC %md
# MAGIC Primero creamos una tabla de dimension para tener algo más de juego

# COMMAND ----------

# MAGIC %md
# MAGIC > Copia este contenido en una nueva celda

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ```python
# MAGIC -- 1. Crear la tabla con nombres y tipos de columnas
# MAGIC CREATE OR REPLACE TABLE sesion1.data.dim_producto (
# MAGIC     product_id       INT,
# MAGIC     nombre_producto  STRING,
# MAGIC     categoria        STRING,
# MAGIC     tipo_dispositivo STRING,
# MAGIC     es_periferico    BOOLEAN,
# MAGIC     es_entrada       BOOLEAN,
# MAGIC     es_salida        BOOLEAN
# MAGIC )
# MAGIC USING DELTA;
# MAGIC
# MAGIC -- 2. Insertar los datos
# MAGIC INSERT INTO sesion1.data.dim_producto VALUES
# MAGIC     (1,  'Mouse',        'Accesorios',     'Entrada',         TRUE,  TRUE,  FALSE),
# MAGIC     (2,  'Teclado',      'Accesorios',     'Entrada',         TRUE,  TRUE,  FALSE),
# MAGIC     (3,  'Webcam',       'Multimedia',     'Entrada/Salida',  TRUE,  TRUE,  TRUE),
# MAGIC     (4,  'Microfono',    'Multimedia',     'Entrada',         TRUE,  TRUE,  FALSE),
# MAGIC     (5,  'Altavoces',    'Multimedia',     'Salida',          TRUE,  FALSE, TRUE),
# MAGIC     (6,  'Disco Duro',   'Almacenamiento', 'Almacenamiento',  FALSE, FALSE, FALSE),
# MAGIC     (7,  'Auriculares',  'Multimedia',     'Entrada/Salida',  TRUE,  TRUE,  TRUE),
# MAGIC     (8,  'USB',          'Accesorios',     'Almacenamiento',  FALSE, FALSE, FALSE),
# MAGIC     (9,  'Impresora',    'Oficina',        'Salida',          TRUE,  FALSE, TRUE),
# MAGIC     (10, 'Monitor',      'Oficina',        'Salida',          TRUE,  FALSE, TRUE);
# MAGIC
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6.2.1 Creacion de Dashboard mediante consulta SQL

# COMMAND ----------

# MAGIC %md
# MAGIC #### 6.2.1.1 Abrir el Canvas

# COMMAND ----------

# MAGIC %md
# MAGIC Haz click en la parte izquierda "Dashboards" una vez estes en esta seccion haz click arriba a la derecha en "Create dashboard"

# COMMAND ----------

# MAGIC %md
# MAGIC <img src="https://raw.githubusercontent.com/jmartinezceste/Databricks_master/main/photos/sesion1_dashboard2.png" width="1600px"/>

# COMMAND ----------

# MAGIC %md
# MAGIC #### 6.2.1.2 Añadir datos con SQL

# COMMAND ----------

# MAGIC %md
# MAGIC Vamos a añadir la fuente de datos para nuestro dashboard utilizando una **consulta SQL** que combine las dos tablas.
# MAGIC
# MAGIC 1️⃣ Dentro del dashboard, haz clic en la pestaña **Data** (parte superior).  
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC <img src="https://raw.githubusercontent.com/jmartinezceste/Databricks_master/main/photos/sesion1_dashboard3.png" width="1600px"/>

# COMMAND ----------

# MAGIC %md
# MAGIC 2️⃣ Selecciona **Add data** → **SQL query**.  
# MAGIC 3️⃣ Aquí podrás escribir la consulta SQL que utilizará el dashboard como fuente para las visualizaciones.
# MAGIC
# MAGIC En la consulta puedes usar joins, filtros, agregaciones y también parámetros (`:param`) que luego se convertirán en controles interactivos del dashboard.

# COMMAND ----------

# MAGIC %md
# MAGIC <img src="https://raw.githubusercontent.com/jmartinezceste/Databricks_master/main/photos/sesion1_dashboard4.png" width="1600px"/>

# COMMAND ----------

# MAGIC %md
# MAGIC Por último, pega la siguiente consulta SQL en el editor y confirma los parámetros:
# MAGIC
# MAGIC - **fecha_desde → Date**
# MAGIC - **fecha_hasta → Date**
# MAGIC - **categoria → String**

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC SELECT
# MAGIC   date_trunc('month', v.fecha)              AS mes,
# MAGIC   d.categoria,
# MAGIC   v.producto,
# MAGIC   SUM(v.cantidad)                           AS unidades_vendidas,
# MAGIC   SUM(v.cantidad * v.precio)                AS importe_total,
# MAGIC   AVG(v.precio)                             AS precio_medio
# MAGIC FROM sesion1.data.productos v
# MAGIC JOIN sesion1.data.dim_producto d
# MAGIC   ON v.producto = d.nombre_producto
# MAGIC WHERE
# MAGIC   v.fecha BETWEEN :fecha_desde AND :fecha_hasta
# MAGIC   AND (:categoria = 'All' OR d.categoria = :categoria)
# MAGIC GROUP BY
# MAGIC   mes, d.categoria, v.producto
# MAGIC ORDER BY
# MAGIC   mes, importe_total DESC;
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC #### Selecciona para el ultimo año todos (All)
# MAGIC
# MAGIC * fecha_desde
# MAGIC
# MAGIC * fecha_hast = today
# MAGIC
# MAGIC * categoria = All

# COMMAND ----------

# MAGIC %md
# MAGIC <img src="https://raw.githubusercontent.com/jmartinezceste/Databricks_master/main/photos/sesion1_dashboard5.png" width="1600px"/>

# COMMAND ----------

# MAGIC %md
# MAGIC #### 6.2.1.3 Crea Visuales

# COMMAND ----------

# MAGIC %md
# MAGIC Para crear un visual haz click en el siguiente botón

# COMMAND ----------

# MAGIC %md
# MAGIC <img src="https://raw.githubusercontent.com/jmartinezceste/Databricks_master/main/photos/sesion1_dashboard6.png" width="1000px"/>

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Visual 1

# COMMAND ----------

# MAGIC %md
# MAGIC **Visualización:** Line  
# MAGIC **Eje X:** MONTHLY(mes)  
# MAGIC **Eje Y:** SUM(importe_total)
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Visual 2

# COMMAND ----------

# MAGIC %md
# MAGIC **Visualización:** Filtro (Single value)  
# MAGIC **Campo filtrado:** producto  
# MAGIC **Valor por defecto:** All
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Visual 3

# COMMAND ----------

# MAGIC %md
# MAGIC **Visualización:** Counter  
# MAGIC **Campo mostrado:** precio_medio
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Visual 4

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC **Visualizacion:** Counter (indicador numérico)
# MAGIC
# MAGIC **Campo utilizado:** `unidades_vendidas`
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC #### 6.2.1.4 Resultado Aproximado

# COMMAND ----------

# MAGIC %md
# MAGIC <img src="https://raw.githubusercontent.com/jmartinezceste/Databricks_master/main/photos/sesion1_dashboard7.png" width="1600px"/>
