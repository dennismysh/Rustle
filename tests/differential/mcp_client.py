"""Uses the MCP server through the official Python SDK, over the newest protocol and the one before.

Every query in `tests/queries` has to give the rows that `rustle run` gives, also when many are asked at once.
Needs `pip install mcp`.
"""
import asyncio
import json
import os
import subprocess
import sys

from mcp import Client, StdioServerParameters

ROOT = os.path.join(os.path.dirname(__file__), "../..")
RUSTLE = os.path.join(ROOT, "target", os.environ.get("PROFILE", "debug"), "rustle")
SHOP = ["--schema", f"{ROOT}/examples/shop/schema.rustle", "--data", f"{ROOT}/examples/shop"]


def same(a, b, ordered):
    """Sets have no order, at any depth."""
    key = lambda r: sorted(json.dumps(r))
    return a == b if ordered else sorted(map(key, a)) == sorted(map(key, b))


async def main():
    wrong = 0
    for mode in ["auto", "legacy"]:
        async with Client(StdioServerParameters(command=RUSTLE, args=["mcp", *SHOP]), mode=mode) as c:
            print(mode, "speaks", c.protocol_version, "with", c.server_info.name)
            assert "guide" in c.instructions
            print("  tools:", ", ".join(t.name for t in (await c.list_tools()).tools))

            async def ask(n):
                file = f"{ROOT}/tests/queries/{n:02}.rustle"
                r = await c.call_tool("run", {"query": open(file).read(), "limit": 1000})
                got = json.loads(r.content[0].text)
                lines = subprocess.run([RUSTLE, "run", file, *SHOP], capture_output=True, text=True, check=True).stdout
                want = [json.loads(x) for x in lines.splitlines()]
                return not r.is_error and not got["more"] and same(got["rows"], want, got["type"].startswith("["))

            answers = await asyncio.gather(*(ask(n) for n in range(1, 24)))
            print(f"  {sum(answers)} of {len(answers)} queries agree with `rustle run`")
            wrong += answers.count(False)

            r = await c.call_tool("check", {"query": "orders | where status = 'paid'"})
            assert r.is_error and json.loads(r.content[0].text)["error"]["corrected"] == "orders | where status == Paid"
    sys.exit(wrong > 0)


asyncio.run(main())
