# core/__main__.py
import argparse
from engine import run

parser = argparse.ArgumentParser()
parser.add_argument("--fs", required=True)
parser.add_argument("--input", required=True)
parser.add_argument("--output", required=True)
args = parser.parse_args()

run(args.input, args.output, args.fs)
