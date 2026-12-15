import sys
import pandas as pd

size = sys.argv[1]

input_file = f"/workspace/results/phase3/input_{size}.tsv"
output_file = f"/workspace/results/phase3/mr_{size}.tsv"

source = pd.read_csv(input_file, sep="\t", names=["month", "motor_current"])

expected = (
    source.groupby("month")["motor_current"].agg(["count", "sum", "mean"]).sort_index()
)

actual = (
    pd.read_csv(output_file, sep="\t", names=["month", "count", "total", "average"])
    .set_index("month")
    .sort_index()
)

pd.testing.assert_index_equal(expected.index, actual.index)
assert (expected["count"] == actual["count"]).all()
assert (abs(expected["sum"] - actual["total"]) < 1e-5).all()
assert (abs(expected["mean"] - actual["average"]) < 1e-5).all()

print(f"Hadoop Streaming {size}%: RESULTS MATCH")
