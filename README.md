# big-data-final-project

## Making the directories and put the data

1. Go in the container
`docker compose exec bigdata bash`

2. Create the folders inside the hdfs
`hdfs dfs -mkdir -p /data/raw/`
`hdfs dfs -mkdir -p /data/processed/`

3. Put the data inside hadoop
`hdfs dfs -put /workspace/data/*.csv /data/raw/`


