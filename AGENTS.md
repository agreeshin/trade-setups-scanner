# Правила репозитория trade-setups-scanner

## PRD-first

- Источник продуктовых требований и решений: `docs/prd/PRD.md` и связанные документы PRD.
- Если текущее решение владельца не отражено в PRD, сначала внеси корректировки в PRD и только затем меняй код.
- Если решение пользователя противоречит PRD, до изменения PRD и кода запроси у владельца подтверждение изменения PRD, указав противоречие. Не разрешай его молча в пользу кода или нового решения.

## Распределение ресурсов

- Используй максимум доступных CPU и RAM для полезной работы, разумно распределяя их между процессами по текущему спросу. Для новых и изменяемых функций соблюдай [адаптивную политику PRD](docs/prd/capacity.md#адаптивное-распределение-ресурсов).
- Не привязывай параллелизм к конкретному серверу и не умножай бюджет на число задач. Проверяй освобождение ресурсов, паритет результатов и продвижение конкурирующих задач под нагрузкой без ущерба для live/API.

## Безопасный повторный деплой

- Перед повторным деплоем на сервер используй штатный maintenance drain/resume по `docs/prd/analytics.md`, §11.1.1. Не подменяй обслуживание пользовательскими Stop/Start, отменой дочерних заданий или очисткой истории.
- Сначала зафиксируй исходное состояние обслуживания и активные работы. Через авторизованный `POST /v1/continuous-studies/maintenance/drain` закрой допуск новых continuous-цепочек всех затрагиваемых пользователей; проверь состояние через GET этого API.
- Для каждого разрешённого деплоя новой фичи с перезапуском continuous runtime делай горячую замену без ожидания полного `drained`: закрой допуск новых цепочек и обеспечь совместимое продолжение того же исследования с сохранённой контрольной точки. Жди полного `drained` перед заменой, только если владелец явно потребовал этого для данного релиза.
- До раннего cutover fail-closed докажи для каждого active head: `activeChains == resumableChains`, committed frozen manifest, совместимые target-version/checkpoint/identity/hash/fence/start/cutoff/deadline/retries; отсутствие running/queued non-resumable manual, replay, analytics, restore и другого controller; пригодный проверенный backup по классу релиза; cooperative graceful shutdown без SIGKILL. Один `resumableChains` недостаточен. Если проверка не проходит, не перезапускай сервис и сообщи конкретный блокер; не переключайся на ожидание `drained` без указания владельца.
- Backup после закрытия admission можно делать при resumable active-chain: он должен включать committed manifest/checkpoint, но не требует её terminal finalize. Не восстанавливай backup поверх последующих production writes ради обычного rollback.
- Сохраняй maintenance-флаг при замене сервиса. После запуска проверь здоровье, конфигурацию/историю и восстановление **той же** chain с прежними ID, входами, checkpoint sequence и исходным дедлайном; исключи duplicate next study. Для research/post-chain и live проверь реальное продвижение, не только `active`.
- После успешной проверки сними установленную для этого деплоя паузу через `POST /v1/continuous-studies/maintenance/resume` и проверь возобновление работы. Не открывай допуск, если он был закрыт до обслуживания; не запускай ранее остановленные процессы и не сбрасывай retries. При ошибке восстановления сохрани паузу и сообщи причину; откат на несовместимый старый бинарник запрещён.

## Соразмерные проверки релиза

- Классифицируй diff по максимальному риску: `static` (только web/assets), `compatible-app` (backend без schema/persisted-format/write-semantics изменений), `stateful` (migration, data-writer, persisted format или recovery semantics). Не применяй stateful-runbook к меньшему классу.
- `static`: один image build, связанные frontend checks, image-only replacement без drain/DB backup; после запуска HTTP/assets и один smoke изменённого UI.
- `compatible-app`: один immutable build и связанные tests. Fresh full backup не нужен при пригодном недавнем verified backup и неизменном persisted contract. Если перезапускается continuous runtime, нужны early-cutover guards, graceful shutdown и same-chain recovery; после запуска health/auth, изменённый API/use-case и одно progression proof.
- `stateful`: fresh backup только затрагиваемых БД, migration/schema check, ключевые identities/cursors и один репрезентативный affected-path smoke/progression. Не обходи все инструменты, когорты и исторические записи без конкретного риска.
- Собирай и полноценно тестируй revision один раз. Medved — canary; на TV передавай те же artifacts без rebuild и полного повторного test suite. При одинаковом host contract на TV достаточно lineage/config, health и одного key-smoke.
- Делай один bounded pre-snapshot и один post-snapshot. Не повторяй неизменные guards из-за произвольного TTL, не создавай evidence helpers и матрицы ради процесса. Расширяй проверки только при сбое, изменившемся состоянии, различии host contract или конкретном тяжёлом риске; после выполнения критериев класса останавливайся.
- Crash/corruption/fencing и полную checkpoint-recovery кампанию запускай только когда diff меняет recovery/persistence contract. Новые production writes запрещают restore старого backup, но не совместимый image rollback с доказанной поддержкой текущей schema/private state; при неизвестной совместимости делай forward fix.

## Инвентаризация серверных изменений

При внесении изменений на сервер, на котором разворачивается приложение,
необходимо пополнять документацию по инвентаризации в `docs/invent/`.
Каждый сервер имеет отдельный файл `<имя-сервера>.md` с перечнем всех
изменений: установленные пакеты, созданные файлы и директории, конфигурация
сервисов, сетевые порты, маршруты и т.д.

**Важно:** каталог `docs/invent/` добавлен в `.gitignore` и не попадает
в удалённый репозиторий. Это позволяет хранить детали конкретной
инфраструктуры (IP-адреса, имена хостов, пути, порты) только в локальной
копии, не раскрывая их публично.
