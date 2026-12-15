# DS4300 Project 2: Boston Neighborhood Airbnb Price and Landmark Density
Jack Harmeling\
Joshua Jung

Our ELT pipeline answers the questions "do Boston Airbnb listings cost more in neighborhoods with many historic landmarks?" and "which landmark-rich Boston neighborhoods have the cheapest median Airbnb prices?". We load Inside Airbnb's Boston listings and the City of Boston's landmarks data into PostgreSQL and Boston neighborhood boundaries into MongoDB. The pipeline extracts all three, unchanged, into an S3 data lake. Each of the three datasets is cleaned into an Iceberg table, then joined on neighborhood name in one table with each neighborhood's area, landmarks per square kilometer, median price, and active listing count registered in the Glue data catalog. Our two aforementioned queries are saved in Athena and their results are output with each pipeline run. 

## Business Questions
Which Boston neighbourhoods have the most historic landmarks per km², and how does their median Airbnb price compare with low-landmark neighbourhoods?\
Which neighborhoods offer the lowest airbnb rental price per number of historical landmarks?

## Datasets
[Inside Airbnb's Boston listings and neighborhood boundaries](https://insideairbnb.com/get-the-data/)\
[Boston Landmarks Commision's Landmarks](https://data.boston.gov/dataset/boston-landmarks-commission-blc-landmarks)

These datasets provide a CSV of Airbnb listings in Boston (1), a geojson of Boston's neighborhood boundaries (1), and a CSV of Boston historical landmark locations and information (2). 

## How to Run
1. Have Docker Desktop installed and running
2. Keep port 4566 free for Floci
3. 'docker compose up --build' runs the entire pipeline (should take 2-3 minutes on most machines)
4. You'll know the pipeline ran to completion successfuly when you see '===== Pipeline finished' and 'pipeline-1 exited with code 0' output, with the output of the three saved Athena queries directly above. 



