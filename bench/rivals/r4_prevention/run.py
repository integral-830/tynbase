from pathlib import Path
from control import main

if __name__ == "__main__":
    raise SystemExit(main("R4", Path(__file__).with_name("setup.sql")))
