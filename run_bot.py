import time
import json
from bot_core import EthBot


def main():
    print("Starting ETH bot backend...", flush=True)

    bot = EthBot()
    bot.start()

    try:
        while True:
            print("\n================ STATUS SNAPSHOT ================", flush=True)
            print(json.dumps(bot.get_status(), indent=2), flush=True)

            print("\n---------------- RECENT LOGS ----------------", flush=True)
            logs = bot.get_logs(limit=10)
            if logs:
                for line in logs:
                    print(line, flush=True)
            else:
                print("(no logs yet)", flush=True)

            time.sleep(10)

    except KeyboardInterrupt:
        print("\nStopping bot...", flush=True)
        bot.stop()
        time.sleep(2)
        print("Stopped.", flush=True)


if __name__ == "__main__":
    main()