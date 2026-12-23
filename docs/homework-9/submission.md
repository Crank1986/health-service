# ДЗ №9 - Распределённая транзакция Saga

## Паттерн

`Orders` оркестрирует оформление заказа через RabbitMQ. Биллинг списывает деньги, склад резервирует товар, а доставка бронирует курьера на выбранный слот. Каждый участник выполняет свою операцию в локальной транзакции PostgreSQL.

| Результат шага | Действие оркестратора |
| --- | --- |
| Биллинг отказал | Переводит заказ в `rejected` |
| Склад отказал после оплаты | Возвращает платёж, затем переводит заказ в `rejected` |
| Доставка отказала после резерва товара | Снимает резерв, возвращает платёж, затем переводит заказ в `rejected` |
| Все три шага выполнены | Переводит заказ в `completed` |

`POST /orders` принимает `price` в копейках, `product_id`, `quantity` и `slot_id`. Клиент получает `201` с заказом в состоянии `pending` и может опрашивать `GET /orders/{order_id}` до итогового статуса. Во время компенсаций статус остаётся `pending`.

Оркестратор сохраняет новый этап и следующую команду в таблицу outbox одной транзакцией. Отправитель удаляет команду из outbox после подтверждения её публикации RabbitMQ. Если отправка повторяется, UUID команды сохраняется. Участники возвращают сохранённый результат той же команды, а `Orders` применяет ответ только для ожидаемого `command_id`.

Saga подходит для этого процесса, поскольку возврат денег и снятие резерва выражаются отдельными бизнес-операциями, а клиент может дождаться результата асинхронно. При двухфазном коммите подготовленные транзакции удерживали бы блокировки до решения общего координатора. Оркестрация хранит порядок шагов и компенсаций в `Orders`, а RabbitMQ переиспользуется из ДЗ №8.

## Установка в Minikube

Выполняйте команды из корня репозитория в shell, совместимом с Bash. Нужны Docker, Minikube, kubectl, Helm, OpenSSL, jq и curl. Для Newman дополнительно нужны Node.js и npm. Используются профиль и контекст `minikube` и namespace `hs`.

### Чистый профиль

Этот раздел нужен при первой установке. На рабочем стенде ДЗ №8 с готовыми базовыми миграциями переходите к разделу «Базы и миграции саги».

```bash
minikube start --profile minikube --driver docker
kubectl --context minikube apply -f K8s/ns.yaml
kubectl --context minikube get storageclass standard

kubectl --context minikube -n hs create secret generic postgres-credentials \
  --from-literal=CUSTOM_USER=user_app \
  --from-literal=postgres-password="$(openssl rand -hex 32)" \
  --from-literal=CUSTOM_PASSWORD="$(openssl rand -hex 32)"

for base_db in billing orders; do
  kubectl --context minikube -n hs create secret generic "hw8-${base_db}-db-credentials" \
    --from-literal=postgres-password="$(openssl rand -hex 32)" \
    --from-literal=CUSTOM_PASSWORD="$(openssl rand -hex 32)" || break
done

kubectl --context minikube -n hs create secret generic hw8-rabbitmq-credentials \
  --from-literal=RABBITMQ_DEFAULT_USER=app \
  --from-literal=RABBITMQ_DEFAULT_PASS="$(openssl rand -hex 32)"
kubectl --context minikube -n hs create secret generic jwt-signing \
  --from-literal=JWT_SIGNING_KEY="$(openssl rand -hex 32)"
kubectl --context minikube -n hs create secret generic hw8-notifications-service-token \
  --from-literal=NOTIFICATIONS_SERVICE_TOKEN="$(openssl rand -hex 32)"
```

Секрет `hw8-notifications-service-token` указан в манифесте сервиса пользователей. Для сценария саги отдельный Deployment уведомлений не требуется.

```bash
helm install users-db oci://registry-1.docker.io/cloudpirates/postgres \
  --kube-context minikube -n hs --version 0.21.2 \
  --values helm/postgres/values.yaml --wait --timeout 5m

for base_db in billing orders; do
  base_db_user="${base_db}_app"
  if [ "$base_db" = billing ]; then base_db_user=billing; fi
  helm install "${base_db}-db" oci://registry-1.docker.io/cloudpirates/postgres \
    --kube-context minikube -n hs --version 0.21.2 \
    --values helm/postgres/values.yaml \
    --set-string "auth.existingSecret=hw8-${base_db}-db-credentials" \
    --set-string "customUser.existingSecret=hw8-${base_db}-db-credentials" \
    --set-string "customUser.name=${base_db_user}" \
    --set-string "customUser.database=${base_db}_db" \
    --wait --timeout 5m || break
done

kubectl --context minikube apply -f K8s/migrations-configmap.yaml -f K8s/migrations-job.yaml
kubectl --context minikube -n hs wait --for=condition=complete job/users-migration-001 --timeout=120s
kubectl --context minikube apply -f K8s/migrations-auth-job.yaml
kubectl --context minikube -n hs wait --for=condition=complete job/users-migration-002 --timeout=120s

for base_db in billing orders; do
  kubectl --context minikube -n hs create configmap "${base_db}-migrations" \
    --from-file="migrations/${base_db}/" --dry-run=client -o yaml |
    kubectl --context minikube apply -f - || break
done

kubectl --context minikube apply -f K8s/migrations-billing-job.yaml -f K8s/migrations-orders-job.yaml
kubectl --context minikube -n hs wait --for=condition=complete \
  job/billing-migration-001-002 job/orders-migration-001 --timeout=120s
```

### Базы и миграции саги

Создайте базы склада и курьеров. Если Secret или Helm-релиз уже существует, используйте его и пропустите соответствующий шаг создания. К следующему блоку переходите после готовности обеих баз.

```bash
for worker_db in warehouse courier; do
  kubectl --context minikube -n hs create secret generic "hw9-${worker_db}-db-credentials" \
    --from-literal=postgres-password="$(openssl rand -hex 32)" \
    --from-literal=CUSTOM_PASSWORD="$(openssl rand -hex 32)" || break

  helm install "${worker_db}-db" oci://registry-1.docker.io/cloudpirates/postgres \
    --kube-context minikube -n hs --version 0.21.2 \
    --values helm/postgres/values.yaml \
    --set-string "auth.existingSecret=hw9-${worker_db}-db-credentials" \
    --set-string "customUser.existingSecret=hw9-${worker_db}-db-credentials" \
    --set-string "customUser.name=${worker_db}_app" \
    --set-string "customUser.database=${worker_db}_db" \
    --wait --timeout 5m || break
done
```

```bash
for saga_db in billing orders warehouse courier; do
  kubectl --context minikube -n hs create configmap "hw9-${saga_db}-migrations" \
    --from-file="migrations/${saga_db}/" --dry-run=client -o yaml |
    kubectl --context minikube apply -f - || break
done

kubectl --context minikube apply -f K8s/migrations-saga-jobs.yaml
kubectl --context minikube -n hs wait --for=condition=complete \
  job/billing-migration-003 job/orders-migration-002 \
  job/warehouse-migration-001 job/courier-migration-001 --timeout=180s
```

### RabbitMQ

```bash
kubectl --context minikube apply -f K8s/RabbitMQ/
kubectl --context minikube -n hs rollout status statefulset/rabbitmq --timeout=180s

kubectl --context minikube -n hs exec rabbitmq-0 -- \
  cat /etc/rabbitmq/hw8/definitions.json |
  jq -e '(["billing.saga.commands", "warehouse.saga.commands",
           "courier.saga.commands", "orders.saga.results"] - [.queues[].name]) | length == 0'
```

Если проверка вернула `false`, дождитесь обновления смонтированного ConfigMap и повторите её. После `true` импортируйте определения.

```bash
kubectl --context minikube -n hs exec rabbitmq-0 -- \
  rabbitmqctl import_definitions /etc/rabbitmq/hw8/definitions.json

kubectl --context minikube -n hs exec rabbitmq-0 -- rabbitmqctl list_bindings |
  grep -E '^otus\.events[[:space:]].*[[:space:]]saga\.(billing\.commands|warehouse\.commands|courier\.commands|orders\.results)[[:space:]]'
```

Импорт асинхронный. Перед запуском сервисов убедитесь, что вывод содержит все четыре привязки `otus.events` для саги.

### Образы и Deployment

Если сервис пользователей ещё не развёрнут, соберите его и загрузите образ в Minikube.

```bash
docker build --build-arg GO_PACKAGE=. --build-arg HTTP_PORT=8000 --tag otus-hw8-users:local .
minikube --profile minikube image load --daemon otus-hw8-users:local
```

Соберите и загрузите четыре образа ДЗ №9.

```bash
for saga_app in billing orders warehouse courier; do
  case "$saga_app" in
    billing) saga_port=8001 ;;
    orders) saga_port=8002 ;;
    *) saga_port=8000 ;;
  esac

  docker build --build-arg "GO_PACKAGE=./cmd/${saga_app}" \
    --build-arg "HTTP_PORT=${saga_port}" --tag "otus-hw9-${saga_app}:local" . || break
  minikube --profile minikube image load --daemon "otus-hw9-${saga_app}:local" || break
done

kubectl --context minikube apply -f K8s/app-configmap.yaml -f K8s/svc.yaml -f K8s/dp.yaml
kubectl --context minikube apply -f K8s/billing.yaml -f K8s/orders.yaml -f K8s/saga-workers.yaml

for saga_deployment in health-service billing orders warehouse courier; do
  kubectl --context minikube -n hs rollout status "deployment/${saga_deployment}" --timeout=180s || break
done

kubectl --context minikube -n hs exec rabbitmq-0 -- rabbitmqctl list_queues name consumers |
  grep -E '^(billing|warehouse|courier|orders)\.saga\.(commands|results)[[:space:]]'
```

При одной реплике каждого сервиса ожидается по одному подписчику у каждой из четырёх очередей саги.

### Доступ через arch.homework

Если в кластере ещё нет контроллера Ingress с классом `nginx`, установите его.

```bash
helm repo add ingress-nginx https://kubernetes.github.io/ingress-nginx/
helm repo update
helm install nginx ingress-nginx/ingress-nginx \
  --kube-context minikube -n hs --version 4.15.1 \
  --set controller.service.type=LoadBalancer --wait --timeout 5m
```

Примените Ingress. Для проверенной конфигурации macOS с драйвером Docker добавьте `127.0.0.1 arch.homework` в `/etc/hosts` и оставьте `minikube --profile minikube tunnel` работающим в отдельном терминале.

```bash
kubectl --context minikube apply -f K8s/ingress.yaml
curl --noproxy arch.homework --include --max-time 10 http://arch.homework/health/
```

Ожидается `200` с телом `{"status":"OK"}`.

## Проверка Postman и Newman

Коллекция [OTUS ДЗ №9 - Сага заказа](../../K8s/postman/saga.postman_collection.json) содержит начальное значение `baseUrl` = `http://arch.homework`. Импортируйте JSON в Postman или выполните одну итерацию через Newman.

```bash
NO_PROXY=arch.homework,localhost,127.0.0.1 \
no_proxy=arch.homework,localhost,127.0.0.1 \
npx --yes newman@6.2.3 run K8s/postman/saga.postman_collection.json \
  --delay-request 300 --timeout-request 10000 --timeout 180000 \
  --bail failure --reporters cli --color off
```

Перед прогоном нужны 10 единиц товара `101`, нулевой остаток товара `102` и свободные слоты `1001` и `1002`. Эти данные создают первые миграции склада и курьеров. Успешные заказы меняют остатки и занимают слоты, поэтому для повторного прогона нужен тестовый стенд с теми же исходными данными.

| Сценарий | Итог заказа | Баланс после, коп. |
| --- | --- | ---: |
| Успешный заказ | `completed` | 70 000 |
| Недостаточно денег | `rejected`, `insufficient_funds` | 70 000 |
| Недостаточно товара | `rejected`, `insufficient_stock` | 70 000 |
| Слот курьера занят | `rejected`, `courier_slot_unavailable` | 70 000 |
| Покупка девяти оставшихся единиц товара | `completed` | 40 000 |

Последняя покупка подтверждает снятие резерва после отказа доставки. Из начальных 10 единиц первая успешная покупка расходует одну, поэтому без компенсации на складе осталось бы восемь вместо девяти.

Подтверждённый прогон Newman 6.2.3 от 20 декабря 2026 года выполнен через `http://arch.homework` на Minikube после обновления стенда ДЗ №8. Результат - **53 запроса, 53 проверки, 0 ошибок**, 17,9 с. Число запросов зависит от количества опросов статуса заказа.
