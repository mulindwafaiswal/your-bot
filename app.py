from flask import Flask, render_template, jsonify, request, Response
from bot_core import EthBot
from functools import wraps
from dotenv import load_dotenv
import os
import logging

# Load environment variables from .env
load_dotenv()

app = Flask(__name__)
bot = EthBot()

# ============================================
# PASSWORD CONFIG
# ============================================
USERNAME = os.getenv("WEB_USERNAME", "admin")
PASSWORD = os.getenv("WEB_PASSWORD", "change_me")


# ============================================
# BASIC AUTH
# ============================================
def check_auth(username, password):
    return username == USERNAME and password == PASSWORD


def authenticate():
    return Response(
        "Authentication required",
        401,
        {"WWW-Authenticate": 'Basic realm="Login Required"'}
    )


def requires_auth(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        auth = request.authorization
        if not auth or not check_auth(auth.username, auth.password):
            return authenticate()
        return f(*args, **kwargs)
    return decorated


# ============================================
# ROUTES
# ============================================
@app.route("/")
@requires_auth
def index():
    return render_template("index.html")


@app.route("/api/status", methods=["GET"])
@requires_auth
def api_status():
    return jsonify(bot.get_status())


@app.route("/api/logs", methods=["GET"])
@requires_auth
def api_logs():
    # limit=0 means return all logs
    limit = request.args.get("limit", default=0, type=int)
    return jsonify({"logs": bot.get_logs(limit=limit)})


@app.route("/api/start", methods=["POST"])
@requires_auth
def api_start():
    if not bot.is_running():
        bot.start()
        return jsonify({"ok": True, "message": "Bot started."})
    return jsonify({"ok": True, "message": "Bot is already running."})


@app.route("/api/stop", methods=["POST"])
@requires_auth
def api_stop():
    if bot.is_running():
        bot.stop()
        return jsonify({"ok": True, "message": "Bot stop requested."})
    return jsonify({"ok": True, "message": "Bot is not running."})


# ============================================
# RUN
# ============================================
if __name__ == "__main__":
    werkzeug_log = logging.getLogger("werkzeug")
    werkzeug_log.setLevel(logging.ERROR)

    app.run(host="0.0.0.0", port=5000, debug=False)
