# coordinator-plan

## Граница

Crate преобразует один parsed statement в исполняемый `Plan`: разрешает объекты и типы, связывает `EvalExpr`, выбирает access path и выражает операторы через `PlanNode`. Он не исполняет план и не изменяет каталог или данные.

## Входные точки

- `src/planner.rs`: единственный planning seam.
- `src/query_planner.rs`: `QueryPlanner`, общий `FunctionRegistry`, маршрутизация compilers и post-passes.
- `src/plan.rs`: контракт `Plan`, `PlanNode`, side plans и generated programs.
- `src/plan_ctx.rs`, `src/bind/`: область видимости, доступы, CTE и ресурсы statement.
- `src/compile/select.rs`, `insert.rs`, остальные `compile/*`: компиляция конкретных операторов и реляционных узлов.
- `src/access.rs`, `access_path.rs`: scan leaves и выбор пути доступа.

## Инварианты

- Планирование читает один `CatalogSnapshot` и, когда передан, один pinned storage snapshot. Оценки статистики не меняют состояние хранения.
- Имена источников разрешаются в явный `DatabaseId`; исполнитель не должен повторно зависеть от текущей базы сессии.
- `StatementAccess` и общие `TableFunctionBindResources` распространяются на вложенные views, CTE, subqueries и table functions. Оптимизация не обходит авторизацию.
- `result_columns` и `result_types` описывают один и тот же порядок выхода. Идентификаторы CTE, subqueries и register indexes остаются согласованными с side tables и `EvalExpr`.
- `Plan::mutates` отражает необходимость завершить участников storage statement. `INSERT` всегда создаёт изменяющий план.
- Выбор sorting-key, projection, skipping, vector или text path меняет стоимость, но не результат: NULL, ошибки выражений, collation, порядок и LIMIT сохраняют SQL-семантику.
- Parallel post-pass выполняется над окончательной формой плана. Независимость узла должна быть доказана, а не выведена из одного частного запроса.
- DDL и служебные statements возвращают явную ошибку маршрутизации: их выполняет `coordinator-engine`.

## Маршрут изменения

Новый `PlanNode` требует компилятора и исчерпывающей поддержки в executor. Новое выражение обычно затрагивает binder, `coordinator-expr` и реестр функций, но не создаёт отдельный планировщик. Изменение формы плана обновляет SELECT/INSERT-сценарий в `knowledge/CONTEXT.md`.
