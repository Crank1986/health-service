# ДЗ №10 - Идемпотентность создания заказа

## Паттерн

`POST /orders` реализует паттерн Idempotent Receiver. Клиент передаёт `Idempotency-Key` и использует тот же ключ при повторе запроса. PostgreSQL гарантирует уникальность пары `(user_id, idempotency_key)`. Заказ, начальное состояние саги и первая команда в outbox сохраняются одной транзакцией.

При повторе с тем же ключом и теми же параметрами сервис возвращает исходный `201 Created` с прежним ID. Повтор завершает обработку до записи новой команды в outbox. Если цена, товар, количество или слот отличаются, сервис возвращает `409 Conflict` с кодом `idempotency_key_conflict`. Текущий статус заказа доступен через `GET /orders/{id}`. Для запросов без ключа сохраняется обычное создание заказа.

## Установка

Используется Minikube, контекст `minikube` и namespace `hs`. Для чистого стенда сначала выполните установку ДЗ №9 из коммита `a6430b2`, затем вернитесь в каталог ДЗ №10. На рабочем стенде ДЗ №9 начните с команд ниже. Выполняйте их из корня репозитория. [Установка ДЗ №9](../homework-9/submission.md#установка-в-minikube)

```bash
kubectl --context minikube apply -f K8s/ns.yaml

kubectl --context minikube -n hs create configmap hw10-orders-migrations \
  --from-file=migrations/orders/003_add_idempotency_key.sql \
  --dry-run=client -o yaml |
  kubectl --context minikube -n hs apply -f -

kubectl --context minikube -n hs apply \
  -f K8s/migrations-orders-idempotency-job.yaml
kubectl --context minikube -n hs wait \
  --for=condition=complete job/orders-migration-003 --timeout=120s
```

После успешной миграции соберите и разверните `Orders`.

```bash
docker build --build-arg GO_PACKAGE=./cmd/orders \
  --build-arg HTTP_PORT=8002 --tag otus-hw10-orders:local .

minikube --profile minikube image load --daemon otus-hw10-orders:local
kubectl --context minikube -n hs apply -f K8s/orders.yaml
kubectl --context minikube -n hs rollout status deployment/orders --timeout=180s
```

## Проверка в Postman

Добавьте тестовый товар `1101` в базу склада.

```bash
kubectl --context minikube -n hs exec warehouse-db-postgres-0 -- \
  psql --username=warehouse_app --dbname=warehouse_db --no-password \
  --command='INSERT INTO warehouse_stock (product_id, available)
             VALUES (1101, 10)
             ON CONFLICT (product_id) DO NOTHING;'
```

Импортируйте коллекцию и запустите все запросы в Collection Runner. Начальное значение `baseUrl` равно `http://arch.homework`. На macOS оставьте `minikube --profile minikube tunnel` работающим в отдельном терминале. [Коллекция ДЗ №10](<../../K8s/postman/OTUS ДЗ №10 - Идемпотентность заказа.postman_collection.json>)

| Сценарий | Ожидаемый результат |
|---|---|
| Повтор с тем же ключом и параметрами | `201`, тот же ID заказа |
| Повтор с тем же ключом и другой ценой | `409`, `idempotency_key_conflict` |
| Завершение саги первого заказа | `completed`, баланс `70000` после одного списания `30000` из `100000` копеек |
| Создание заказа с новым ключом | `201`, другой ID заказа |

По умолчанию коллекция использует товар `1101` и слот `1003`. Перед повторным прогоном убедитесь, что товар есть в наличии, и задайте в `testSlotId` свободный слот. Успешный заказ занимает использованный слот.

Подтверждённый прогон в Postman через `http://arch.homework` - 79 проверок, 0 ошибок. Число проверок зависит от количества опросов статуса заказа.
