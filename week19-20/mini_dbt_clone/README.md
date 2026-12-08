\# Mini dbt Clone



A lightweight Python-based SQL transformation tool inspired by dbt. It provides SQL model parsing, dependency management, PostgreSQL execution, table and view materialization, model selection, and HTML documentation.



\## 1. Project Architecture



The project is divided into the following modules:



\- `parser.py` – Parses SQL models and resolves `ref()` and `source()` references.

\- `dag.py` – Builds the dependency graph, validates dependencies, and detects circular dependencies.

\- `runner.py` – Compiles and executes SQL models against PostgreSQL.

\- `config.py` – Loads project and database configuration.

\- `docs.py` – Generates static HTML documentation.

\- `cli.py` – Provides the command-line interface.



\## 2. Installation



Requirements:

\- Python 3.10 or later

\- PostgreSQL

\- pip



Install dependencies:



```bash

pip install -r requirements.txt

pip install -e .

```



\## 3. Sample Project



The `sample\_project` directory contains six SQL models.



\### Staging Models

\- `stg\_actors`

\- `stg\_events`

\- `stg\_repos`



\### Transformation Models

\- `actor\_event\_summary`

\- `customer\_event\_summary`

\- `repo\_event\_summary`



The sample models use three source tables:



\- `fact\_events`

\- `dim\_actor`

\- `dim\_repo`



The sample SQL assumes the following columns:



```text

fact\_events(event\_id, actor\_id, repo\_id, event\_type, created\_at)

dim\_actor(actor\_id, login)

dim\_repo(repo\_id, name)

```



These are illustrative assumptions and should be verified against the actual Week 6–7 warehouse schema before integration.



\## 4. Database Configuration



Enter the sample project directory:



```powershell

cd sample\_project

```



Copy the example profile:



```powershell

Copy-Item profiles.example.yml profiles.yml

```



Update `profiles.yml` with the correct PostgreSQL host, port, username, password, database, and output schema.



Database credentials must not be committed to GitHub.



\## 5. Command-Line Usage



Run commands from inside `sample\_project`.



Compile models:



```bash

python -m mini\_dbt.cli compile

```



Execute all models:



```bash

python -m mini\_dbt.cli run

```



Execute a selected model and its downstream models:



```bash

python -m mini\_dbt.cli run --select actor\_event\_summary+

```



Generate documentation:



```bash

python -m mini\_dbt.cli docs generate

```



Compiled SQL is stored in `target/compiled/`, while generated HTML documentation is stored in `target/index.html`.



\## 6. Dependency Management



Model dependencies are identified through `ref()` references.



The dependency graph determines the correct execution order. Missing model references and circular dependencies are rejected with clear errors.



The `model\_name+` selector includes the selected model and its downstream models.



\## 7. Materializations



Two materialization types are supported:



\- \*\*Table:\*\* Creates a physical PostgreSQL table from a model query.

\- \*\*View:\*\* Creates a PostgreSQL view from a model query.



Existing relations are checked before replacement.



\## 8. Documentation



The documentation generator produces a static HTML catalog containing:



\- Model names.

\- Compiled SQL.

\- Direct upstream dependencies.

\- Direct downstream dependencies.

\- Column descriptions using `-- @column name: description`.



\## 9. Testing



Run the automated tests from the project root:



```bash

python -m pytest -q

```



The current test suite contains 14 passing tests covering SQL parsing, reference compilation, dependency ordering, model selection, and circular dependency detection.



Live PostgreSQL integration testing remains outstanding and should be completed against a configured test database and the verified warehouse schema.



\## 10. Current Scope and Limitations



Supported features:

\- SQL model parsing.

\- `ref()` and declared `source()` references.

\- Dependency graph validation.

\- Circular dependency detection.

\- PostgreSQL table and view materializations.

\- Downstream model selection.

\- Static HTML documentation.



Not currently implemented:

\- General-purpose Jinja templating.

\- Incremental models.

\- Seeds and snapshots.

\- Packages.

\- Full dbt compatibility.



This project demonstrates the core concepts of SQL transformation workflows and dependency-driven model execution.

