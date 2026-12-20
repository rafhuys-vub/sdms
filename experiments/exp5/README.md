Run this experiment:


 ```bash
   cd ../..

   # 1. clean up and start fresh cluster
   docker compose --profile scaleout --profile extra down -v
   docker compose up -d starrocks-fe starrocks-be-0 starrocks-be-1 starrocks-be-2
   sleep 40

   # 2. data in a colocation group
   ROWS=2000000 DAYS=5 BUCKETS=8 USERS=100000 REPLICAS=1 COLOCATE=g_e5 ./gen_data.sh

   # 3. run the experiment
   uv run experiments/exp5/exp_5.py

   # 4. plot results
   uv run experiments/exp5/plot.py experiments/exp5/results/your_run
 ```