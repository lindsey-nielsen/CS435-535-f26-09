import numpy as np
from pyspark import StorageLevel
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("project4-q1").getOrCreate()
df = spark.read.csv("hdfs:///user/julietbremang/project4/Lion_collar_data_processed.csv",
                    header=True, inferSchema=True, nullValue="NA")

def to_step(item):
    (lion, step), rows = item
    a = np.array(list(rows), dtype=float)   # used, dist_m, night, dry
    y, d, night, dry = a.T
    d = d / 1000.0                          # assumes metres; gives km
    X = np.column_stack([d, d*night, d*dry, d*night*dry])
    return lion, X, y

all_steps = (df.rdd
    .map(lambda r: ((r["id"], r["step_id_"]),
                    (int(r["case_"]), r["Dist_human"], r["Night"], r["Dry_season"])))
    .groupByKey(64).map(to_step).persist(StorageLevel.MEMORY_AND_DISK))
steps = all_steps.filter(lambda s: s[2].sum() == 1)
print("Steps total:", all_steps.count(), "Steps used:", steps.count())

def stats(s, b):
    lion, X, y = s
    eta = X @ b
    m = eta.max()
    p = np.exp(eta - m)
    total = p.sum()
    p /= total
    mean = p @ X
    ll = y @ eta - m - np.log(total)
    score = y @ X - mean
    info = (X * p[:, None]).T @ X - np.outer(mean, mean)
    return lion, ll, score, info

def total_stats(b):
    return steps.map(lambda s: stats(s, b)[1:]).treeReduce(
        lambda u, v: (u[0]+v[0], u[1]+v[1], u[2]+v[2]))

b = np.zeros(4)
converged = False
for i in range(25):
    ll, g, H = total_stats(b)
    delta = np.linalg.solve(H, g)
    print("iteration", i, "log-likelihood", ll)
    b = b + delta
    if np.abs(delta).max() < 1e-6:
        converged = True
        break
print("Converged:", converged)

# Standard errors clustered by lion
H = total_stats(b)[2]
scores = steps.map(lambda s: (s[0], stats(s, b)[2])).reduceByKey(np.add).values().collect()
G = len(scores)
meat = sum(np.outer(s, s) for s in scores)
Hinv = np.linalg.inv(H)
V = Hinv @ meat @ Hinv * G / (G - 1)

def report(label, c):
    c = np.array(c, dtype=float)
    est, se = c @ b, np.sqrt(c @ V @ c)
    print(f"{label:28s} {est: .4f}  95% CI [{est-1.96*se: .4f}, {est+1.96*se: .4f}]")

print("\nCoefficients (per km)")
for name, row in zip(["dist", "dist x night", "dist x dry", "dist x night x dry"], np.eye(4)):
    report(name, row)
print("\nDistance effect by condition")
report("wet, day", [1, 0, 0, 0])
report("wet, night", [1, 1, 0, 0])
report("dry, day", [1, 0, 1, 0])
report("dry, night", [1, 1, 1, 1])
spark.stop()
