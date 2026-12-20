"""Run from the project root. Data and runtime artifacts stay on this machine."""
import argparse
import runpy
import sys


def main():
    parser = argparse.ArgumentParser(prog="quantstream", description=__doc__)
    parser.add_argument("command", choices=("verify","benchmark","integration","live","demo","serve"))
    command = parser.parse_args(sys.argv[1:2]).command
    del sys.argv[1]
    if command == "serve":
        import uvicorn
        uvicorn.run("quantstream.api:app", host="127.0.0.1", port=8000)
    else:
        runpy.run_module("quantstream."+command,run_name="__main__")


if __name__ == "__main__":
    main()

