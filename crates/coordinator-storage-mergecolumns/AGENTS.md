# coordinator-storage-mergecolumns

## Граница

Crate реализует persistent MergeColumns: неизменяемые части, колоночные гранулы, первичный и data skipping indexes, projections, vector/text indexes, мутации, TTL, слияния и recovery. SQL-диспетчеризация и общие storage-контракты остаются в других crate.

## Входные точки

- `src/lib.rs`: `MergeColumnsEngine`, capabilities, validation и recovery.
- `src/table.rs`: `MergeColumnsTable`, scan/append/finish и mutation hooks.
- `src/parts.rs`, `src/part/`: активные наборы, имена, metadata, reader/writer части.
- `src/write.rs`, `insert_intent.rs`: staged parts и атомарная публикация INSERT.
- `src/scan.rs`, `skip_index.rs`: гранулы, selections, pruning и PREWHERE.
- `src/merge.rs`, `background.rs`, `selector.rs`: выбор и выполнение maintenance.
- `src/mutation.rs`, `mutate.rs`, `ttl.rs`: durable mutations и lifecycle.
- `src/vector_index.rs`, `text_index.rs`: неизменяемые поисковые блоки и кандидаты.

## Инварианты

- Опубликованная версия части неизменяема. Мутация или merge создаёт новую версию с hard links на неизменённые файлы либо новую часть и атомарно переключает snapshot набора; старый читатель продолжает использовать свою версию.
- INSERT сначала записывает все временные части. Одна часть публикуется атомарным rename в final name. Для нескольких частей `PendingInsert` перечисляет всю группу, а rename pending в committed — единственный durable commit point; recovery удаляет pending-группу целиком и сохраняет committed-группу целиком.
- После соответствующего commit point `PartSet::swap` публикует всю группу без обычного fallible шага. До commit point любые перемещения откатываются либо однозначно разрешаются recovery; ошибка directory sync после него возвращается уже с опубликованной группой.
- `index_step` фиксирует гранулы уже записанных частей и не меняется через `CHANGE TABLE`. Остальные настройки проверяются до публикации нового определения.
- Pruning по ключу, projection или data skipping index не создаёт ложных отрицаний. Delete masks и row candidates применяются до выдачи строк; PREWHERE сохраняет NULL и ошибки исходного WHERE.
- Vector/text top-k сначала формирует кандидатов на одном snapshot, применяет заданную filter-стратегию и глобальный ranking, затем читает payload победителей по `(part, row)`. Повреждённый вспомогательный блок не делает недоступными корректные исходные данные.
- Обычный merge без TTL и cleanup не меняют логические строки. Mutations и TTL применяют только объявленные изменения через новую версию снимка; старые читатели остаются на прежнем снимке. Отмена проверяется между единицами работы, а неопубликованные части удаляет обработчик задачи, `discard` или recovery.
- Файловые операции идут через `FileStore`, чтобы участвовать в disks, snapshots и recovery journal. `PartSets` адресуется UUID; `PartCache` и поисковые caches учитывают отведённую им серверную память.

## Маршрут изменения

Изменение формата части охватывает writer, reader, metadata, recovery и очистку как один сценарий. Новый scan path сначала получает нейтральный `ScanRequest`/plan contract. Поведение TTL, индексов и recovery дополнительно сверяется с `knowledge/CONTEXT.md` и обновляет его при изменении.
