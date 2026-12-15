import os
from flask import Flask, jsonify, render_template
import psycopg
from psycopg.rows import dict_row

app = Flask(__name__)


@app.route("/")
def home():
    return render_template("index.html")


@app.route("/api/students")
def get_students():
    with psycopg.connect(
        host="localhost",
        port=5432,
        dbname="19,11,2026",
        user="postgres",
        password=os.environ["DB_PASSWORD"],
        row_factory=dict_row,
    ) as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT student_id, full_name, score
                FROM public.students23
                ORDER BY student_id
            """)
            students = cur.fetchall()

    return jsonify(students)


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=5000)