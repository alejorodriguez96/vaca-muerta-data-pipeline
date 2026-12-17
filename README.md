# Vaca Muerta Data Pipeline

Data Application que estima cuánto vale, en dólares y en pesos, el petróleo que produce cada empresa en Vaca Muerta.

Cruza tres fuentes públicas: la producción por pozo que publica la Secretaría de Energía, el precio del Brent de la EIA y el dólar oficial del BCRA. Vaca Muerta es el motor económico de Neuquén, y quería trabajar con datos de la región.

Responde preguntas como:
- ¿Cuánto vale hoy un barril de petróleo en pesos?
- ¿Cuánto vale la producción de petróleo de cada empresa, mes a mes?
- ¿Cuántos pozos tiene produciendo cada empresa?

Por ejemplo: en octubre de 2026, YPF produjo en Vaca Muerta unos 11,1 millones de barriles de petróleo, que a precio Brent promedio del mes valían unos 1.375 millones de dólares.

**Video de la demo:** [link al video](PEGAR_LINK_AL_VIDEO)

## Fuentes de datos

| Fuente | Qué trae | Frecuencia | Cómo se pide |
|---|---|---|---|
| BCRA, Estadísticas Cambiarias | Dólar oficial | Diaria (días hábiles en Argentina) | API REST con rango de fechas |
| EIA (EE.UU.), API v2 | Precio spot del Brent | Diaria, publicada con alrededor de una semana de atraso | API REST con rango de fechas y API key |
| Secretaría de Energía, portal de datos abiertos | Producción no convencional por pozo y mes | Mensual, sin fecha fija de publicación | Archivo CSV completo, descubierto con la API del portal (CKAN) |

## Arquitectura

```
APIs / CSV ──► extracción (Python) ──► bronze ──────────────► silver ──► gold
               fetch → parse          Parquet + tablas raw    vistas     tablas
                                      en Redshift             stg_*      fct_*
               └──────── Airflow ────────┘            └─── dbt, disparado por Assets ───┘
                         Todo corre en Docker Compose
```

El pipeline sigue un enfoque ELT: primero cargo el dato crudo en el warehouse y después lo transformo adentro. Lo elegí en vez de ETL porque así el dato original queda guardado. Si cambia una regla de negocio o encuentro un error en una transformación, puedo reprocesar desde lo que ya tengo, sin volver a pedirle meses de datos a las APIs.

- **Bronze:** el dato tal como llegó de la fuente, guardado en Parquet y cargado en tablas `raw_*` de Redshift. No tiene lógica de negocio.
- **Silver:** vistas `stg_*` hechas con dbt, una por fuente, con nombres claros y la producción convertida a barriles.
- **Gold:** tablas `fct_*` hechas con dbt que responden las preguntas de arriba.

En la extracción solo hago transformaciones de estructura: aplanar el JSON, poner tipos de dato, renombrar columnas y filtrar los pozos de Vaca Muerta. Los cruces entre fuentes y los cálculos van en el warehouse.

### Los tres DAGs

| DAG | Cuándo corre | Qué hace |
|---|---|---|
| `prices_daily` | Lunes a viernes, 9:00 (hora Argentina) | Extrae el dólar y el Brent, los guarda en Parquet y los carga en `raw_bcra_usd` y `raw_eia_brent` |
| `production_weekly` | Lunes, 10:00 | Busca si hay una publicación nueva de producción; si la hay, la descarga, la guarda en Parquet y reemplaza `raw_production` |
| `transform` | Cuando cambian los datos crudos (Assets) | Corre `dbt build`: construye silver y gold y corre los tests de datos |

Extracción, carga y transformación están encadenadas: cada carga declara qué tabla actualiza, y `transform` corre cuando se actualizaron los dos precios o la producción. Así dbt corre cuando llegan datos nuevos, no a una hora fija.

## Estructura del repositorio

```
.
├── .github/workflows/ci.yml           # CI: linter, formato y tests en cada push y PR a main
├── dags/
│   ├── assets.py                      # Assets de Airflow: las tres tablas raw
│   ├── prices_daily.py                # DAG diario de precios (BCRA + EIA)
│   ├── production_weekly.py           # DAG semanal de producción
│   └── transform.py                   # DAG de dbt, disparado por los Assets
├── src/vaca_muerta_data_pipeline/
│   ├── extract/
│   │   ├── bcra.py                    # Extracción del dólar oficial
│   │   ├── eia.py                     # Extracción del Brent
│   │   └── production.py              # Descubrimiento, descarga y filtro de la producción
│   ├── load/
│   │   └── warehouse.py               # Creación de tablas raw y carga idempotente en Redshift
│   ├── bronze.py                      # Guardado en Parquet particionado
│   └── dates.py                       # Partición de rangos de fechas en tramos
├── transform/                         # Proyecto dbt
│   ├── dbt_project.yml                # Configuración: silver como vistas, gold como tablas
│   ├── profiles.yml                   # Conexión a Redshift por variables de entorno
│   ├── models/staging/                # Silver: stg_bcra_usd, stg_eia_brent, stg_production
│   ├── models/marts/                  # Gold: fct_barrel_price_ars, fct_production_value_monthly
│   └── tests/                         # Test propio: una fila por empresa y mes
├── tests/                             # Tests unitarios (pytest)
├── Dockerfile                         # Imagen de Airflow con el paquete y dbt instalados
├── docker-compose.yaml                # Airflow (LocalExecutor) + Postgres para sus metadatos
├── .env.example                       # Variables de entorno a completar
├── pyproject.toml                     # Dependencias y configuración del proyecto
└── uv.lock                            # Versiones exactas de todas las dependencias
```

## Cómo correrlo

Requisitos: [Docker Desktop](https://www.docker.com/products/docker-desktop/) con al menos 4 GB de memoria, Git, y [uv](https://docs.astral.sh/uv/) para correr los tests localmente.

1. Clonar el repositorio:

```bash
git clone https://github.com/jeremiasHerr/vaca-muerta-data-pipeline.git
cd vaca-muerta-data-pipeline
```

2. Crear el archivo de variables de entorno y completarlo:

```bash
cp .env.example .env
```

| Variable | Qué va |
|---|---|
| `EIA_API_KEY` | API key gratuita de la EIA ([registro](https://www.eia.gov/opendata/register.php)) |
| `AIRFLOW_UID` | Dejar `50000` (en Linux, el resultado de `id -u`) |
| `REDSHIFT_SCHEMA` | Schema de Redshift donde se crean las tablas |
| `AIRFLOW_CONN_REDSHIFT` | Conexión a Redshift en JSON. Ojo: el campo `schema` es el nombre de la **base de datos** |

3. Levantar Airflow:

```bash
docker compose up -d --build
```

La primera vez tarda unos minutos. Cuando `docker compose ps` muestre los servicios como `healthy`, la interfaz queda en http://localhost:8080 (usuario `airflow`, contraseña `airflow`).

4. Activar los tres DAGs desde la interfaz. Para cargar la historia de precios, disparar `prices_daily` con **Trigger** y completar los parámetros `start` y `end` (por ejemplo, `2024-01-01` y la fecha de ayer). Después disparar `production_weekly`. `transform` corre solo cuando terminan las cargas.

5. Consultar el resultado en Redshift:

```sql
select month, company, producing_oil_wells, round(oil_bbl) as bbl, round(oil_value_usd) as usd
from "<tu_schema>".fct_production_value_monthly
order by month desc, oil_value_usd desc
limit 10;
```

Para correr los tests y el linter fuera de Docker:

```bash
uv sync
uv run pytest
uv run ruff check .
uv run ruff format --check .
```

## Decisiones de diseño

### Extracción

**Separar el pedido a la API de la transformación.** Cada fuente tiene una función que pide los datos (`fetch`), otra que convierte la respuesta en tabla (`parse`) y otra que une las dos (`extract`). `parse` no toca la red, así que se puede testear en el CI con datos de ejemplo.

**Contrato de columnas.** Cada `parse` devuelve siempre las mismas columnas, aunque no haya datos. Un feriado sin cotizaciones devuelve una tabla vacía, no un error.

**Fecha del dato y fecha de extracción.** Cada fila tiene la fecha a la que corresponde el dato y un `extracted_at` con el momento en que la trajo el pipeline, en UTC. Sirve para auditar: si un dato cambia, puedo ver en qué corrida entró.

**A tener en cuenta de la API del BCRA.** Las fechas desde y hasta incluyen los dos extremos. Los días sin cotización no vienen en la respuesta. Devuelve como máximo 1.000 registros por pedido, por eso los rangos largos se piden en tramos de 365 días.

**La API key de la EIA va en un header.** Si fuera en la URL, quedaría escrita en los logs y en los mensajes de error.

**La EIA es lenta e inestable.** Con rangos largos tardaba más de 30 segundos en responder, y a veces devolvía `504 Gateway Timeout`. Lo resolví en dos niveles: un timeout de lectura de 120 segundos con tramos de 90 días, y reintentos por pedido con espera creciente (backoff exponencial) ante errores 5xx. Los reintentos de Airflow quedan para cuando falla la tarea entera.

**La producción se descubre por API, no con un link fijo.** El link del archivo cambió cuando reorganizaron el portal. Ahora uso la API del portal (CKAN) para buscar el archivo por su nombre exacto y obtener su URL y fecha de publicación. Si no hay exactamente un archivo con ese nombre, el pipeline frena.

**Descarga segura.** El CSV pesa unos 150 MB. Se descarga de a pedazos (streaming), así la memoria no crece con el tamaño del archivo. Se escribe primero como `.part` y se renombra al terminar: si la descarga se corta, nunca queda un archivo incompleto con el nombre final.

**Filtro por formación, no por provincia.** La cuenca Neuquina tiene varias formaciones, y no todo lo que se produce en Neuquén es Vaca Muerta. Filtro por la columna `formacion`, normalizada. Las unidades quedan en el nombre de cada columna (`oil_m3`, `gas_thousand_m3`) porque el gas viene en miles de m³.

### Orquestación y carga

**Fechas del intervalo, nunca `today()`.** Uso `CronDataIntervalTimetable`: cada corrida procesa el intervalo que acaba de cerrar, así reprocesar una corrida vieja trae los datos de esa fecha. Como la EIA publica con atraso, cada corrida diaria recarga también los últimos 10 días.

**Backfill con parámetros.** `prices_daily` acepta `start` y `end`. Una sola corrida trae años de precios con el mismo código y la misma idempotencia. Lo prefiero al backfill de Airflow, que crearía una corrida por día, porque las dos APIs aceptan rangos.

**Idempotencia.** En precios, la carga borra el rango de fechas de la corrida y lo vuelve a insertar, en una sola transacción: si el insert falla, se deshace el borrado. La producción viene siempre con la historia completa (las declaraciones juradas se corrigen), así que se reemplaza la tabla entera. Uso `DELETE` y no `TRUNCATE` porque en Redshift `TRUNCATE` confirma la transacción por su cuenta. Si la publicación ya estaba cargada, la tarea se saltea.

**Extract y load en tareas separadas.** Si falla la carga a Redshift, el reintento no vuelve a llamar a la API: el Parquet ya está guardado.

**Las tablas se crean en una tarea propia.** Al principio, las dos cargas de precios creaban las tablas en paralelo y Redshift rechazaba una de las dos. Ahora `create_tables` corre una vez antes de las cargas, y cada DAG tiene como máximo una corrida activa.

**Inserts por lotes.** Cada `INSERT` lleva 1.000 filas, así la producción entra en unas 230 sentencias en vez de 227 mil. Lo ideal en Redshift es `COPY` desde S3, pero no tengo un bucket y con este volumen alcanza.

**El schema va entre comillas.** El schema que uso empieza con un número, y en SQL ese nombre solo es válido entre comillas. Todos los nombres de tabla se arman en una sola función que lo resuelve.

**Airflow 3.4 con LocalExecutor.** Partí del `docker-compose.yaml` oficial de Airflow 3.4.0 y saqué Celery, Redis y Flower, que sirven para repartir tareas entre muchas máquinas. Para tres DAGs chicos alcanza con ejecutar las tareas en el mismo contenedor.

**Imagen propia.** El `Dockerfile` instala el paquete del pipeline con las versiones de librerías que fija Airflow (constraints), para no romper sus dependencias. dbt va en un entorno virtual aparte dentro de la imagen por la misma razón.

**Credenciales.** Viven solo en `.env`, que no entra al repositorio ni a la imagen de Docker. dbt recibe los datos de la conexión de Airflow al correr, así la contraseña está en un solo lugar.

### Transformación

**Silver como vistas, gold como tablas.** Silver solo renombra y convierte unidades, así que recalcularlo es barato. Gold son agregaciones que se consultan seguido, y conviene guardarlas calculadas.

**Precios promedio del mes para valorizar la producción.** La producción es mensual, así que la multiplico por el Brent y el dólar promedio de ese mes, no por el precio de un día puntual.

**Todo en un mismo schema.** Las capas se distinguen por prefijo (`raw_`, `stg_`, `fct_`).

**pandas, sin Spark.** El archivo más grande pesa unos 150 MB y Vaca Muerta son unas 227 mil filas. Spark tiene sentido cuando los datos no entran en una sola máquina, que no es el caso.

## Extras implementados

| Extra | Dónde está |
|---|---|
| **ELT en capas** | Bronze (Parquet + `raw_*`), silver (`stg_*`) y gold (`fct_*`). Ver [Arquitectura](#arquitectura) |
| **Múltiples fuentes** | BCRA, EIA y Secretaría de Energía, combinadas en `fct_production_value_monthly` y `fct_barrel_price_ars` |
| **Data marts** | `fct_barrel_price_ars` (barril en pesos por día) y `fct_production_value_monthly` (valor mensual de la producción por empresa), creados con SQL en Redshift |
| **dbt** | Proyecto en `transform/`: 5 modelos y 15 tests de datos (`unique`, `not_null` y un test propio de una fila por empresa y mes), corridos por Airflow con `dbt build` |
| **Múltiples PRs** | Una rama y un PR por etapa, cada uno con descripción y CI en verde |
| **Linting en CI** | `ruff check` y `ruff format --check` en GitHub Actions |

## Limitaciones

- El valor es una estimación a precio Brent internacional, no lo que facturaron las empresas: el crudo local (Medanito) tiene su propio precio, y hay contratos y retenciones.
- Solo valorizo el petróleo, no el gas.
- Las fuentes siguen calendarios distintos: el BCRA, los feriados de Argentina; el Brent, los de EE.UU. y Londres. El barril en pesos solo existe para los días con las dos cotizaciones.
- La producción se publica con alrededor de un mes de atraso.
- Los precios están cargados desde 2024, así que el valor mensual existe desde enero de 2024.
- Airflow corre en una máquina local: las corridas programadas solo ocurren con la computadora encendida.

## Próximos pasos

- Una dimensión de pozos con historial de cambios (SCD2): hay pozos que cambiaron de empresa o de estado.
- Cotización de las acciones de YPF, Vista y Pampa, para compararla con la producción.
- Llevarlo a un servidor y sumar un dashboard sobre las tablas de gold.
