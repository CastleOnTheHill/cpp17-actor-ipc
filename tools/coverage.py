import json
import os
import pathlib
import shutil
import subprocess
import sys

root = pathlib.Path(__file__).resolve().parents[1]
build = pathlib.Path(sys.argv[1]).resolve()
folder = build / "coverage"
folder.mkdir(exist_ok=True)
for old in folder.glob("*.profraw"):
    old.unlink()


def Tool(name):
    path = shutil.which(name)
    if path:
        return path
    return subprocess.check_output(["xcrun", "--find", name], text=True).strip()


def Run(*args, **kwargs):
    subprocess.run(args, cwd=build, check=True, **kwargs)


binaries = sys.argv[2:]
objects = [binaries[0]]
for binary in binaries[1:]:
    objects.extend(["-object", binary])
profile = folder / "runtime.profdata"
environment = dict(os.environ, LLVM_PROFILE_FILE=str(folder / "%m-%p.profraw"))
Run("ctest", "--output-on-failure", env=environment)
Run(Tool("llvm-profdata"), "merge", "-sparse", *folder.glob("*.profraw"), "-o", profile)
files = sorted(p for part in ["include","src"] for p in (root / part).rglob("*")
               if p.suffix in {".cpp", ".h"})
flags = [*objects, "-instr-profile=" + str(profile), "-sources", *files]
tool = Tool("llvm-cov")
with (folder / "report.txt").open("w") as report:
    Run(tool, "report", *flags, stdout=report)
print((folder / "report.txt").read_text())
with (folder / "summary.json").open("w") as summary:
    Run(tool, "export", "-summary-only", *flags, stdout=summary)
Run(tool,"show","-show-branches=count","-format=html","-output-dir="+str(folder / "html"), *flags)
data = json.loads((folder / "summary.json").read_text())["data"][0]
totals = data["totals"]
for metric in ("lines", "branches"):
    if not totals[metric]["count"] or totals[metric]["percent"] < 90:
        sys.exit("Runtime coverage below 90% for " + metric)
