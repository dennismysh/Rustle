"""Asks a stand-in model about random reviews, again and again while the reviews change, some answers don't fit, and some
runs are killed halfway. After each run the table has to hold exactly the right answers, and no question that has a
usable answer may be asked again.

    python3 tests/differential/ask.py [ROUNDS] [SEED]
"""
import csv
import hashlib
import json
import os
import random
import signal
import subprocess
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
RUSTLE = os.path.join(ROOT, "target", os.environ.get("PROFILE", "debug"), "rustle")
SCHEMA = """
enum Mood { happy, angry, neither }
table reviews { key id: Id  text: Text  stars: Int?  tags: many tags via review }
table tags { key id: Int  review: reviews  name: Text }
table moods { key review: reviews  mood: Mood  sure: Decimal  words: Int?  note: Text? }
ask moods "QUESTION" = reviews | select { review: id, text, stars, tags: this.tags | select { name } }
"""
WORDS = ["good", "bad", "mug", 'a "quote"', "comma, here", "é", "line\nbreak", "\\", "{", "]", "'", "null", " "]


def model():
    """What a question should get. The answer depends on nothing but the question, whatever the order of a set."""
    text = sys.stdin.read()
    asked = json.loads(text)
    with open("calls", "a") as f:
        f.write(text + "\n")
    row, h = asked["row"], pick(asked["question"], asked["row"])
    time.sleep(0.002)
    if slips(asked) and not os.path.exists("sober"):
        print(["oops", "{}", '{"mood":"sad","sure":1,"words":null,"note":null}'][h[1] % 3])
        sys.exit(h[2] % 2)
    print(json.dumps(answer(asked["question"], row)))


def pick(question, row):
    same = [question, row["text"], row["stars"], sorted({t["name"] for t in row["tags"]})]
    return hashlib.sha256(json.dumps(same).encode()).digest()


def slips(asked):
    """Whether the model gets this one wrong, unless it is sober."""
    return pick(asked["question"], asked["row"])[0] < 40


def answer(question, row):
    h = pick(question, row)
    note = [None, "", row["text"], f"{h[4]}, \"{row['text']}\""][h[3] % 4]
    return {
        "mood": ["happy", "angry", "neither"][h[5] % 3],
        "sure": h[6] / 100,
        "words": None if h[7] < 60 else h[7],
        "note": note,
    }


def cell(v):
    return "" if v is None else " ".join(x.strip() for x in v.split("\n")).strip()


def main():
    rounds = int(sys.argv[1]) if len(sys.argv) > 1 else 40
    r = random.Random(int(sys.argv[2]) if len(sys.argv) > 2 else 1)
    d = tempfile.mkdtemp(prefix="rustle-ask-")
    os.chdir(d)
    at = lambda n: os.path.join(d, n)
    reviews, new, killed, wrong, asked = {}, 1, 0, 0, 0
    prints, saved, question = {}, set(), "How do they feel?"
    text = lambda: " ".join(r.choice(WORDS) for _ in range(r.randint(1, 3)))
    for n in range(rounds):
        for _ in range(r.randint(0, 25)):
            reviews[new] = [text(), r.choice([None, 1, 5]), [r.choice("abc") for _ in range(r.randint(0, 3))]]
            new += 1
        for k in r.sample(sorted(reviews), min(len(reviews), r.randint(0, 6))):
            if r.random() < 0.5:
                del reviews[k]
            else:
                reviews[k][0] = text()
        if r.random() < 0.15:
            question = r.choice(["How do they feel?", "What is \u00e9 mood?", "Why?"])
        with open("s.rustle", "w") as f:
            f.write(SCHEMA.replace("QUESTION", question))
        rows, tags = list(reviews.items()), [(k, t) for k, v in reviews.items() for t in v[2]]
        r.shuffle(rows)
        r.shuffle(tags)
        with open("reviews.csv", "w", newline="") as f:
            csv.writer(f).writerows([("id", "text", "stars"), *((k, v[0], v[1]) for k, v in rows)])
        with open("tags.csv", "w", newline="") as f:
            csv.writer(f).writerows([("id", "review", "name"), *((i, k, t) for i, (k, t) in enumerate(tags))])
        sober = r.random() < 0.3
        if sober:
            open("sober", "w").close()
        elif os.path.exists("sober"):
            os.remove("sober")
        open("calls", "w").close()
        command = [RUSTLE, "ask", "s.rustle", "--model", f"{sys.executable} {os.path.abspath(FILE)} --model"]
        run = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        cut = r.random() < 0.3
        if cut:
            time.sleep(r.uniform(0.05, 0.6))
            run.send_signal(signal.SIGKILL)
        out, err = run.communicate()
        stopped = run.returncode == -signal.SIGKILL
        killed += stopped
        time.sleep(0.2 if stopped else 0)  # commands that were still running
        lines = open("calls").read().splitlines()
        for x in lines:
            assert hashlib.sha256(x.encode()).hexdigest() not in saved, f"round {n}: asked again: {x}"
        calls = [json.loads(x) for x in lines]
        asked += len(calls)
        logged = set()
        if os.path.exists("moods.asked.jsonl"):
            logged = {json.loads(x)["asked"] for x in open("moods.asked.jsonl") if x.endswith("}\n") and '"answer":' in x}
        # Only answers that were on their way when a run was killed are lost, at most as many as run at once.
        right = {hashlib.sha256(x.encode()).hexdigest() for x, c in zip(lines, calls) if sober or not slips(c)}
        assert saved <= logged <= saved | right and len(saved | right) - len(logged) <= 4 * stopped, n
        saved = logged
        prints.update((pick(c["question"], c["row"]), hashlib.sha256(x.encode()).hexdigest()) for x, c in zip(lines, calls))
        if stopped:
            continue
        want, odd = {}, 0
        for k, (t, stars, names) in reviews.items():
            row = {"text": t, "stars": stars, "tags": [{"name": x} for x in names]}
            h = pick(question, row)
            if h[0] < 40 and prints.get(h) not in saved:
                odd += 1
                continue
            a = answer(question, row)
            want[str(k)] = [a["mood"], a["sure"], "" if a["words"] is None else str(a["words"]), cell(a["note"])]
        wrong += odd
        assert (run.returncode == 0) == (odd == 0), (n, odd, out, err)
        if want or not reviews:
            with open("moods.csv", newline="") as f:
                got = {x[0]: [x[1], float(x[2]), *x[3:]] for x in list(csv.reader(f))[1:]}
            assert got == want, (n, at("moods.csv"), {k: (got.get(k), want.get(k)) for k in {*got, *want} if got.get(k) != want.get(k)})
            q = "moods | select { id: this.review.id, note, sure } | sort id"
            with open("q.rustle", "w") as f:
                f.write(q)
            back = subprocess.run([RUSTLE, "run", "q.rustle", "--schema", "s.rustle"], capture_output=True, text=True)
            assert back.returncode == 0, back.stderr
            read = {str(x["id"]): x["note"] or "" for x in map(json.loads, back.stdout.splitlines())}
            assert read == {k: v[3] for k, v in want.items()}, n
    print(f"{rounds} rounds agree: {asked} commands, {killed} runs killed halfway, {wrong} rows without a usable answer")


FILE = os.path.abspath(__file__)
if __name__ == "__main__":
    model() if sys.argv[1:] == ["--model"] else main()
