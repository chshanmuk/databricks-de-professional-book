"""Build a mock exam page from a question list: python3 gen.py <module> <out.md> <title> <seed>"""
import importlib.util, random, sys, collections
spec = importlib.util.spec_from_file_location("q", sys.argv[1]); m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
qs = list(m.QUESTIONS); random.Random(int(sys.argv[4])).shuffle(qs)
want = {1:14,2:7,3:7,4:6,5:9,6:5,7:3,8:6,9:3}
got = collections.Counter(q[0] for q in qs)
assert dict(got) == want, (dict(got), want)
rng = random.Random(int(sys.argv[4]) + 1)
def reshuffle(q):
    sec, stem, opts, ans, why = q
    if any("above" in o.lower() for o in opts):
        return q
    idx = list(range(len(opts))); rng.shuffle(idx)
    new = [opts[i] for i in idx]
    old = ["ABCDE".index(a) for a in ans.split(",")]
    nans = ",".join(sorted("ABCDE"[idx.index(o)] for o in old))
    return (sec, stem, new, nans, why)
qs = [reshuffle(q) for q in qs]
letters = collections.Counter(q[3].split(",")[0] for q in qs); print("answer letters", dict(letters))
out = [m.HEADER, '<div class="mock-exam" data-minutes="120" markdown>', ""]
for i, (sec, stem, opts, ans, why) in enumerate(qs, 1):
    assert len(opts) in (4, 5) and all(a in "ABCDE"[:len(opts)] for a in ans.split(","))
    out.append(f'<div class="mcq" data-answer="{ans}" data-section="{sec}" markdown>')
    out.append(f"**Q{i}.** {stem}\n")
    for L, o in zip("ABCDE", opts):
        out.append(f"- {L}. {o}")
    out.append(f'\n??? success "Answer"\n    **{ans.replace(",", " and ")}.** {why}\n</div>\n')
out.append("</div>\n")
out.append(m.FOOTER)
open(sys.argv[2], "w").write("\n".join(out)); print("wrote", len(qs), "questions")
