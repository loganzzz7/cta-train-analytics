import happybase

from flask import Flask, jsonify, render_template


app = Flask(__name__)

HBASE_HOST = "localhost"

TABLES = {
    "live": "lzhang16_cta_live_routes",
    "routes": "lzhang16_cta_route_stats",
    "stations": "lzhang16_cta_station_stats",
    "hourly": "lzhang16_cta_hourly_stats",
    "activity": "lzhang16_cta_route_activity",
}


def decode_row(row_key, data):
    """decode HBase row into normal python dict"""
    row = {
        "row_key": row_key.decode("utf-8")
    }

    for column, value in data.items():
        # stats:total -> total
        column_name = column.decode("utf-8").split(":")[1]
        row[column_name] = value.decode("utf-8")

    return row


def read_table(table_name):
    """read all rows from HBase table"""
    connection = happybase.Connection(HBASE_HOST)
    connection.open()

    try:
        table = connection.table(table_name)

        rows = [
            decode_row(row_key, data)
            for row_key, data in table.scan()
        ]

        return rows

    finally:
        connection.close()


@app.route("/")
def index():
    """show dashboard"""
    return render_template("index.html")


@app.route("/api/live")
def live():
    """get live route stats"""
    return jsonify(
        read_table(TABLES["live"])
    )


@app.route("/api/routes")
def routes():
    """get historical route stats"""
    return jsonify(
        read_table(TABLES["routes"])
    )


@app.route("/api/stations")
def stations():
    """get historical station stats"""
    return jsonify(
        read_table(TABLES["stations"])
    )


@app.route("/api/hourly")
def hourly():
    """get historical hourly stats"""
    return jsonify(
        read_table(TABLES["hourly"])
    )


@app.route("/api/activity")
def activity():
    """get historical route activity"""
    return jsonify(
        read_table(TABLES["activity"])
    )


if __name__ == "__main__":
    app.run(
        host="0.0.0.0",
        port=5000,
        debug=False,
    )