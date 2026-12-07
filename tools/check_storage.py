"""Storage checker for the demo (Umna).

Each peer in the demo keeps its chunks in a folder  storage_<port>/  with files named
<file_id>_<chunk_index>.chunk   (for example  3f2a9c1d4b7e8a00_17.chunk).
This tool looks at ALL these folders and proves the two storage requirements of the assignment:
  1. every chunk is stored on at least 2 peers
  2. no single peer holds a complete file

Run it in the folder where you started the demo peers:
    python tools/check_storage.py
Self-test (no demo needed):
    python tools/check_storage.py --selftest
"""
import glob
import os
import sys
import tempfile





def scan(pattern="storage_*"):
  """(docstring waisa hi rehne dein)"""
  holdings = {}
  for folder in glob.glob(pattern):
    
    for path in glob.glob(os.path.join(folder, "*.chunk")):
      
      name = os.path.basename(path)

      
      stem = name[:-6]

      
      
      if "_" not in stem:
        continue
      file_id, index = stem.rsplit("_", 1)

      
      if not index.isdigit():
        continue

      
      # add index to set 
      holdings.setdefault(folder, {}).setdefault(file_id, set()).add(int(index))

  return holdings

    

def analyse(holdings):
  result = {}
  # TODO 1: find max index folder from all of the folders,chunks = max + 1
  all_indexes = [
      idx
      for files in holdings.values()
      for idxs in files.values()
      for idx in idxs
  ]
  if not all_indexes:
    return result
  chunks = max(all_indexes) + 1

  # TODO 2: make a list of all file_ids (through union)
  file_ids = sorted(set().union(*(files.keys() for files in holdings.values())))

  for file_id in file_ids:
# TODO 3: make per_peer dictionary (only that folders who have these file)
    per_peer = {
    folder: len(files[file_id])
    for folder, files in holdings.items()
    if file_id in files
}

    # TODO 4: count for every index 0..chunks-1
    copies_per_chunk = [
    sum(1 for files in holdings.values() if i in files.get(file_id, ()))
    for i in range(chunks)
]

    # TODO 5: find min_copies, max_copies 
    min_copies = min(copies_per_chunk)
    max_copies = max(copies_per_chunk)
    # TODO 6: complete_holders list banayein
    complete_holders = sorted(
    folder for folder, count in per_peer.items() if count == chunks
)
    

    result[file_id] = {
        "chunks": chunks,
        "per_peer": per_peer,
        "copies": copies_per_chunk,
        "min_copies": min_copies,
        "max_copies": max_copies,
        "complete_holders": complete_holders,
    }

  return result


def report(result):
    """Print the result. Returns True if both requirements hold for every file."""
    ok = True
    for fid, r in sorted(result.items()):
        print("file %s: %d chunks" % (fid, r["chunks"]))
        for peer, count in sorted(r["per_peer"].items()):
            print("   %-16s holds %3d chunks (%.0f%%)" % (peer, count, 100.0 * count / r["chunks"]))
        print("   copies per chunk: min %d, max %d" % (r["min_copies"], r["max_copies"]))
        if r["min_copies"] < 2:
            print("   PROBLEM: some chunk is stored on fewer than 2 peers")
            ok = False
        if r["complete_holders"]:
            print("   PROBLEM: complete file held by", ", ".join(r["complete_holders"]))
            ok = False
    return ok


def selftest():
    def make(root, layout):
        for folder, files in layout.items():
            os.makedirs(os.path.join(root, folder))
            for name in files:
                open(os.path.join(root, folder, name), "wb").close()

    with tempfile.TemporaryDirectory() as tmp:
        old = os.getcwd()
        os.chdir(tmp)
        try:
            make(tmp, {"storage_a": ["f1_0.chunk", "f1_1.chunk", "f1_2.chunk", "junk.txt", "f1_9.tmp"],
                       "storage_b": ["f1_1.chunk", "f1_2.chunk", "f1_3.chunk"],
                       "storage_c": ["f1_0.chunk", "f1_3.chunk"]})
            h = scan()
            assert h["storage_a"]["f1"] == {0, 1, 2}, h
            r = analyse(h)["f1"]
            assert r["chunks"] == 4 and r["min_copies"] == 2 and r["max_copies"] == 2, r
            assert r["complete_holders"] == [] and r["per_peer"]["storage_b"] == 3, r
        finally:
            os.chdir(old)
    with tempfile.TemporaryDirectory() as tmp:
        old = os.getcwd()
        os.chdir(tmp)
        try:
            make(tmp, {"storage_x": ["g_0.chunk", "g_1.chunk", "g_2.chunk"], "storage_y": ["g_0.chunk"]})
            r = analyse(scan())["g"]
            assert r["complete_holders"] == ["storage_x"] and r["min_copies"] == 1, r
            assert report({"g": r}) is False
        finally:
            os.chdir(old)
    print("selftest passed")


if __name__ == "__main__":
    if "--selftest" in sys.argv:
        selftest()
        sys.exit(0)
    holdings = scan()
    if not holdings:
        sys.exit("no storage_* folders found here. Run this where you started the demo peers.")
    sys.exit(0 if report(analyse(holdings)) else 1)



 
