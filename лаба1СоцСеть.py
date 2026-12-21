import argparse
import random
from neo4j import GraphDatabase

# ---------- Параметры подключения ----------
URI = "bolt://localhost:7687"
AUTH = ("neo4j", "password")


# ---------- Генерация данных проекта ----------
def generate_dataset(num_users=300, num_friendships=900, seed=42):
    random.seed(seed)

    male_names = [
        "Алексей", "Иван", "Дмитрий", "Сергей", "Андрей", "Михаил",
        "Николай", "Павел", "Роман", "Владимир", "Егор", "Максим",
    ]
    female_names = [
        "Мария", "Ольга", "Анна", "Елена", "Татьяна", "Наталья",
        "Ирина", "Светлана", "Юлия", "Екатерина", "Дарья", "Ксения",
    ]
    male_surnames = [
        "Иванов", "Петров", "Сидоров", "Кузнецов", "Смирнов", "Волков",
        "Морозов", "Новиков", "Фёдоров", "Соколов", "Попов", "Лебедев",
        "Козлов", "Новиков", "Медведев", "Орлов", "Киселёв", "Макаров",
    ]
    interests_pool = [
        "музыка", "спорт", "кино", "книги", "путешествия", "фотография",
        "кулинария", "игры", "танцы", "рисование", "программирование",
        "автомобили", "рыбалка", "театр", "йога",
    ]

    users = []
    for person_id in range(1, num_users + 1):
        if random.choice([True, False]):  # True — мужчина, False — женщина
            first_name = random.choice(male_names)
            last_name = random.choice(male_surnames)
        else:
            first_name = random.choice(female_names)
            last_name = random.choice(male_surnames) + "а"

        users.append({
            "id": person_id,
            "name": f"{first_name} {last_name}",
            "interests": random.sample(interests_pool, k=random.randint(2, 4)),
        })

    # Гарантированные связи, чтобы все запросы давали наглядный непустой результат:
    # 1 и 2 имеют общего друга (3); у 1 есть знакомые на расстоянии 2 шагов и рекомендации
    forced_pairs = [(1, 3), (2, 3), (3, 4), (4, 5), (1, 6), (2, 7)]
    used_pairs = {(min(a, b), max(a, b)) for a, b in forced_pairs}

    all_pairs = [
        (i, j)
        for i in range(1, num_users + 1)
        for j in range(i + 1, num_users + 1)
        if (i, j) not in used_pairs and not (i == 1 and j == 2)
    ]
    random.shuffle(all_pairs)

    needed = max(0, num_friendships - len(forced_pairs))
    friendships = forced_pairs + all_pairs[:needed]
    friendships = sorted({(min(a, b), max(a, b)) for a, b in friendships})
    return users, friendships


# ---------- Загрузка в Neo4j ----------
def clear_database(session):
    """Очищает базу. Используется только при запуске с флагом --reset."""
    session.run("MATCH (n) DETACH DELETE n").consume()


def create_constraints(session):
    session.run("""
        CREATE CONSTRAINT person_id_unique IF NOT EXISTS
        FOR (person:Person)
        REQUIRE person.id IS UNIQUE
    """).consume()


def save_person(session, person_id, name, interests):
    session.run("""
        MERGE (person:Person {id: $person_id})
        SET person.name = $name,
            person.interests = $interests
    """, person_id=person_id, name=name, interests=interests).consume()


def save_friendship(session, first_id, second_id):
    if first_id == second_id:
        raise ValueError("Пользователь не может дружить сам с собой")

    left_id, right_id = sorted((first_id, second_id))

    record = session.run("""
        MATCH (left:Person {id: $left_id})
        MATCH (right:Person {id: $right_id})
        MERGE (left)-[friendship:FRIEND]->(right)
        RETURN friendship IS NOT NULL AS saved
    """, left_id=left_id, right_id=right_id).single()

    if record is None:
        raise ValueError("Один или оба пользователя не найдены в базе")


def get_counts(session):
    people = session.run(
        "MATCH (person:Person) RETURN count(person) AS total"
    ).single()["total"]

    friendships = session.run(
        "MATCH ()-[friendship:FRIEND]->() RETURN count(friendship) AS total"
    ).single()["total"]

    return people, friendships


# ---------- Запросы по заданию ----------
def get_friends(session, person_id):
    result = session.run("""
        MATCH (:Person {id: $person_id})-[:FRIEND]-(friend:Person)
        RETURN friend.id AS id,
               friend.name AS name
        ORDER BY name, id
    """, person_id=person_id)
    return [dict(record) for record in result]


def get_common_friends(session, first_id, second_id):
    result = session.run("""
        MATCH (first:Person {id: $first_id})-[:FRIEND]-(common:Person)-[:FRIEND]-(second:Person {id: $second_id})
        WHERE common.id <> first.id AND common.id <> second.id
        RETURN DISTINCT common.id AS id,
                        common.name AS name
        ORDER BY name, id
    """, first_id=first_id, second_id=second_id)
    return [dict(record) for record in result]


def get_users_at_distance_two(session, person_id):
    result = session.run("""
        MATCH (start:Person {id: $person_id})-[:FRIEND]-(middle:Person)-[:FRIEND]-(candidate:Person)
        WHERE candidate.id <> start.id
          AND NOT (start)-[:FRIEND]-(candidate)
        RETURN DISTINCT candidate.id AS id,
                        candidate.name AS name
        ORDER BY name, id
    """, person_id=person_id)
    return [dict(record) for record in result]


def recommend_friends(session, person_id, limit=5):
    result = session.run("""
        MATCH (person:Person {id: $person_id})-[:FRIEND]-(common:Person)-[:FRIEND]-(candidate:Person)
        WHERE candidate.id <> person.id
          AND NOT (person)-[:FRIEND]-(candidate)
        WITH candidate,
             count(DISTINCT common) AS common_count,
             collect(DISTINCT common.name) AS common_friends
        RETURN candidate.id AS id,
               candidate.name AS name,
               common_count,
               common_friends
        ORDER BY common_count DESC, name ASC, id ASC
        LIMIT $limit
    """, person_id=person_id, limit=limit)
    return [dict(record) for record in result]


# ---------- Основной сценарий ----------
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--users", type=int, default=300,
                        help="Количество пользователей (250–400)")
    parser.add_argument("--friendships", type=int, default=900,
                        help="Количество связей дружбы")
    parser.add_argument("--reset", action="store_true",
                        help="Очистить базу перед загрузкой")
    args = parser.parse_args()

    if not (250 <= args.users <= 400):
        print(f"Предупреждение: выбрано {args.users} пользователей (рекомендуется 250–400)")

    users, friendships = generate_dataset(
        num_users=args.users,
        num_friendships=args.friendships,
    )

    driver = GraphDatabase.driver(URI, auth=AUTH)
    try:
        driver.verify_connectivity()
        print("Подключение к Neo4j установлено")

        with driver.session() as session:
            if args.reset:
                clear_database(session)
                print("База очищена (--reset)")

            create_constraints(session)

            for user in users:
                save_person(session, user["id"], user["name"], user["interests"])

            for first_id, second_id in friendships:
                save_friendship(session, first_id, second_id)

            people_count, friendship_count = get_counts(session)
            print(f"Пользователей: {people_count}")
            print(f"Связей дружбы: {friendship_count}")

            print("\n--- Друзья пользователя 1 ---")
            for friend in get_friends(session, 1):
                print(f"  {friend['id']}: {friend['name']}")

            print("\n--- Общие друзья пользователей 1 и 2 ---")
            for friend in get_common_friends(session, 1, 2):
                print(f"  {friend['id']}: {friend['name']}")

            distance_two = get_users_at_distance_two(session, 1)
            print(f"\n--- Пользователи на расстоянии двух связей от 1 (всего {len(distance_two)}) ---")
            for friend in distance_two[:15]:
                print(f"  {friend['id']}: {friend['name']}")
            if len(distance_two) > 15:
                print(f"  ... и ещё {len(distance_two) - 15}")

            print("\n--- Рекомендации друзей для пользователя 1 (до 5) ---")
            for rec in recommend_friends(session, 1, limit=5):
                print(f"  {rec['id']}: {rec['name']} "
                      f"(общих друзей: {rec['common_count']}, "
                      f"это: {', '.join(rec['common_friends'])})")
    finally:
        driver.close()


if __name__ == "__main__":
    main()