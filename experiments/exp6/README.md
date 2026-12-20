Run this experiment:


 ```bash
   cd ../..

   # 1. clean up and start fresh cluster
   docker compose --profile scaleout --profile extra down -v
docker compose --profile scaleout up -d starrocks-fe starrocks-be-0 starrocks-be-1 starrocks-be-2 starrocks-be-3
   sleep 40

   # 2. data in a colocation group
   ROWS=2000000 DAYS=5 BUCKETS=8 REPLICAS=3 ./gen_data.sh

   # 3. run the experiment
   uv run experiments/exp6/exp_6.py

   # 4. plot results
   uv run experiments/exp6/plot.py experiments/exp6/results/your_run
 ```