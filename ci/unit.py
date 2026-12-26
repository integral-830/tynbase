"""Run one test file. Nothing may look green when no test ran or a test was skipped.

Usage: python ci/unit.py <file>
Exit 0 all passed, 1 a test failed, 2 no test ran or one was skipped, 4 any other error.
"""
import importlib.util
import pathlib
import sys
import traceback
import unittest


def main(path):
    path = pathlib.Path(path).resolve()
    sys.path.insert(0, str(path.parent))
    spec = importlib.util.spec_from_file_location(path.stem, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[path.stem] = module
    spec.loader.exec_module(module)
    result = unittest.TextTestRunner(verbosity=1).run(unittest.defaultTestLoader.loadTestsFromModule(module))
    if result.errors:
        return 4
    if result.failures or result.unexpectedSuccesses:
        return 1
    if result.testsRun == 0 or result.skipped:
        print(f"unit: {result.testsRun} tests ran, {len(result.skipped)} skipped", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    try:
        code = main(sys.argv[1])
    except BaseException:  # an import error or an early exit is not a finding, and never a pass
        traceback.print_exc()
        code = 4
    sys.exit(code)
