# MLOps-final

## Описание
Сервис рекомендаций фильмов в реальном времени. Пользователь смотрит фильм -> событие приходит через Kafka -> сервис сразу пересчитывает его топ-10. 
Модель item-kNN (похожие фильмы по истории просмотров) переобучается в Airflow без остановки сервиса. Качество меряется онлайн метрикой hit-rate@10 и 
сравнивается с бейзлайном «самое популярное»

One-pager: [one_pager.pdf](one_pager.pdf)

## Бизнес-ценность
* персональные рекомендации угадывают следующий фильм пользователя почти в 2 раза чаще, чем показ самого популярного (hit-rate@10: 5.9% против 3.0% на 20168 событиях), т е больше просмотров
  из блока рекомендаций и выше удержание
* рекомендации обновляются сразу после каждого просмотра (обработка события - около 1мс), а не раз в сутки
* модель переобучается на новых данных каждые 10 минут без остановки сервиса, новые фильмы попадают в рекомендации автоматически
* качество видно в реальном времени: hit-rate, выигрыш над популярным, покрытие каталога

## Архитектура
```mermaid
flowchart LR
    sim[simulator] -->|события просмотров| kafka[(Kafka<br/>топик events)]
    ui[UI Streamlit<br/>:8501] -->|GET /recommendations<br/>POST /events| api
    api[recommender<br/>FastAPI :8000] -->|POST /events| kafka
    kafka --> api
    api -->|events, recommendations| pg[(PostgreSQL)]
    ui -->|аналитика| pg
    init[init] -->|фильмы, история| pg
    init -->|стартовая модель| models[(том models)]
    airflow[Airflow :8081] -->|retrain_model<br/>каждые 10 мин| models
    airflow -->|quality_mart<br/>каждые 5 мин| pg
    models -->|подмена без перезапуска| api
    api -->|/metrics| prom[Prometheus :9090]
    prom --> grafana[Grafana :3000]
    pg --> grafana
```
* `postgres` - фильмы, история, события, рекомендации, версии модели, витрина `mart_quality`
* `zookeeper`, `kafka`, `kafka-setup` - брокер и топик `events`
* `init` - один раз создает таблицы, загружает данные, обучает стартовую модель
* `recommender` - читает события из Kafka, считает топ-10, пишет в БД, отдает API и метрики
* `simulator` - отправляет в Kafka «будущие» просмотры из датасета, 5 событий в секунду
* `ui` - Streamlit: рекомендации для пользователя и аналитика с фильтрами
* `airflow` - DAG переобучения модели и DAG витрины метрик
* `prometheus`, `grafana` - сбор метрик и дашборд

## Шаг 0: данные
[MovieLens latest-small](https://grouplens.org/datasets/movielens/) (GroupLens): 100836 оценок, 9742 фильма, 610 пользователей. Лицензия разрешает распространение, поэтому данные уже 
лежат в `data/` вместе с `README.txt` датасета, скачивать ничего не нужно

Оценки делятся по времени: первые 80% - история (на ней обучается стартовая модель), последние 20% (20167 событий) симулятор отправляет потоком. 
Так качество меряется честно: рекомендация строится до того, как пользователь посмотрел фильм

## Шаг 1: запуск
```bash
git clone https://github.com/ba-tasya/MLOps-final.git
cd MLOps-final
docker compose up --build -d
```
Через 1-2 минуты все сервисы в состоянии Up (`init` и `kafka-setup` - Exited (0)). Поток событий идет около 67 минут
* UI: http://localhost:8501
* Swagger: http://localhost:8000/docs
* Airflow: http://localhost:8081 (`admin` / `admin`)
* Grafana: http://localhost:3000 (`admin` / `admin`), Dashboards -> Recommender -> Movie recommender
* Prometheus: http://localhost:9090/targets

Перезапуск с нуля (удаляет все данные):
```bash
docker compose down -v
sudo rm -rf logs
docker compose up --build -d
```

## Шаг 2: само задание
### 1. Модель
item-kNN (`app/model.py`):
* матрица «пользователь x фильм», 1 - пользователь оценил фильм
* похожесть фильмов - косинусная близость столбцов (фильмы похожи, если их смотрят одни и те же люди), для каждого фильма хранятся 50 самых похожих
* рекомендации - последние 50 фильмов пользователя «голосуют» за своих соседей с весом похожести, просмотренное убирается, берется топ-10. Если не набралось 10,
  добираются популярными
* фильмы с < 5 оценками не участвуют, по ним похожесть ненадежна

Бейзлайн - топ-10 самых популярных непросмотренных фильмов

Холодный старт:
* новый пользователь без истории получает популярное
* после первого просмотра он сразу получает персональные рекомендации, т к история обновляется онлайн
* новый фильм попадает в модель при ближайшем переобучении, как только у него 5 оценок (число фильмов `n_items` в таблице Model versions растет с каждой версией)

### 2. Поток событий и метрика качества
`recommender` на каждое событие «пользователь посмотрел фильм»:
1. считает топ-10 моделью и популярным до этого просмотра
2. hit = просмотренный фильм был в этом топ-10
3. добавляет фильм в историю, считает новый топ-10, пишет событие и рекомендации в PostgreSQL

hit-rate@10 - доля событий с hit. Ключ сообщения в Kafka - `user_id`, поэтому события одного пользователя обрабатываются по порядку

### 3. Переобучение без остановки и витрина
* DAG `retrain_model` (каждые 10 минут) - обучает модель на истории и всех новых событиях и публикует новую версию (`models/<версия>.npz` + `latest.txt` + строка в `model_versions`).
  `recommender` раз в 5 секунд проверяет `latest.txt` и подменяет модель на лету, на графиках Grafana - оранжевая отметка New model
* DAG `quality_mart` (каждые 5 минут) - витрина `mart_quality`: по 5-минутным интервалам и версиям модели число событий, hit-rate kNN и популярного, покрытие каталога

<img width="1568" height="251" alt="image" src="https://github.com/user-attachments/assets/3bc6309a-1c2a-4ecc-8083-64571b8526c8" />


### 4. UI и API
* вкладка «Рекомендации» - топ-10 и история пользователя, форма «Отметить просмотр» отправляет событие в Kafka через API, после обновления страницы фильм появляется в истории с источником `ui`

<img width="1568" height="462" alt="image" src="https://github.com/user-attachments/assets/f7c72923-b7cd-4e19-b397-70b33c8d9e80" />


* вкладка «Аналитика» - фильтры по периоду, версиям модели и источнику событий: hit-rate, выигрыш kNN, график по минутам, самые рекомендуемые фильмы, последние события

<img width="1568" height="672" alt="image" src="https://github.com/user-attachments/assets/83392fb0-90f1-4d96-9bbf-7995b846be21" />

<img width="1568" height="617" alt="image" src="https://github.com/user-attachments/assets/994d54af-b65d-4c49-947e-8db18ad47323" />


* API - `GET /recommendations/{user_id}`, `POST /events`, `GET /health`, `/metrics`, описание OpenAPI в Swagger

<img width="1568" height="732" alt="image" src="https://github.com/user-attachments/assets/5548bacb-2c51-49fe-9f19-22c752c928fb" />


### 5. Мониторинг и логи
Метрики `recommender` (порт 8000):
* `recsys_events_total` - обработанные события
* `recsys_hits_total{model}` - попадания kNN и популярного
* `recsys_processing_seconds` - время обработки события
* `recsys_errors_total`, `recsys_api_requests_total{endpoint}` - ошибки и запросы к API
* `recsys_model_reloads_total`, `recsys_known_users` - перезагрузки модели и число пользователей

Дашборд Grafana: события в секунду, онлайн hit-rate kNN против популярного, выигрыш kNN, hit-rate и покрытие из витрины, время обработки p50 / p95, запросы и ошибки API, 
топ рекомендуемых фильмов, версии модели

<img width="1399" height="868" alt="image" src="https://github.com/user-attachments/assets/ff161e03-83e4-4054-88c3-51382018e86c" />


Важные события (загрузка модели, события из UI, ошибки) пишутся в `logs/recommender.log`:
```bash
tail -5 logs/recommender.log
```
```
2026-12-16 19:35:00,713 INFO recommender: consuming topic events
2026-12-16 19:35:22,902 INFO recommender: model 20261216T193522 loaded
2026-12-16 19:40:06,614 INFO recommender: model 20261216T194004 loaded
2026-12-16 19:42:25,878 INFO recommender: event from ui: {'user_id': 10, 'movie_id': 3147, 'rating': 5.0, 'source': 'ui'}
2026-12-16 19:50:04,983 INFO recommender: model 20261216T195004 loaded
```

### 6. Результаты
Качество на всем потоке:
| Метрика | Значение |
|---|---|
| события | 20168 (20 167 от симулятора + 1 из UI) |
| hit-rate@10, item-kNN | 5.9% |
| hit-rate@10, популярное | 3.0% |
| выигрыш kNN | x1.98 |
| покрытие каталога за 5 минут | 3-5% |

<img width="1568" height="322" alt="image" src="https://github.com/user-attachments/assets/a1452482-f6d6-4c0c-919e-f38fe35710ad" />



kNN выше популярного почти в каждом 5-минутном интервале. Покрытие каталога низкое: kNN тянется к популярным фильмам, это следующее, что стоит улучшать

Пропускная способность (ноутбук AMD Ryzen AI 7 350, 15 ГБ RAM, Docker в WSL2, замер во время потока):
| Что | Значение |
|---|---|
| API рекомендаций, 2000 запросов в 8 потоков | 765 req/s |
| задержка API, p50 / p95 | 9.8 / 15.5 ms |
| обработка события из Kafka, p50 / p95 | 0.5-0.75 / 1-2.3 ms |
| отставание обработки от потока (lag в Kafka) | 0 |

<img width="1464" height="812" alt="image" src="https://github.com/user-attachments/assets/43be0048-fd0a-44a0-8f20-b601e2218679" />


Замер API:
```bash
docker compose exec recommender python -c "
import time, random, requests
from concurrent.futures import ThreadPoolExecutor
def call(_):
    t = time.perf_counter(); requests.get(f'http://localhost:8000/recommendations/{random.randint(1, 610)}'); return time.perf_counter() - t
start = time.perf_counter()
with ThreadPoolExecutor(8) as ex:
    lat = sorted(ex.map(call, range(2000)))
total = time.perf_counter() - start
print(f'{2000 / total:.0f} req/s, p50 {lat[1000] * 1000:.1f} ms, p95 {lat[1900] * 1000:.1f} ms')
"
```

### 7. Дополнительно
* расширенный мониторинг и логирование - бизнес-метрики (hit-rate, выигрыш, покрытие) в Grafana в реальном времени, логи в файл
* обновление модели без остановки - `retrain_model` + подмена модели на лету
* продвинутый UI + OpenAPI - Streamlit с фильтрами и графиками, Swagger
* сервис инференса в связке с брокером - `recommender` читает события из Kafka, UI отправляет события в Kafka через API
* БД с ETL по расписанию - витрина `mart_quality` от `quality_mart`

## Ограничения
* симулятор отправляет события один раз, повторный запуск без `docker compose down -v` задвоит просмотры
* новые пользователи без истории получают популярное, рекомендаций по жанрам нет
* пароли записаны в `docker-compose.yml` для запуска одной командой, в продакшене они должны быть в секретах
