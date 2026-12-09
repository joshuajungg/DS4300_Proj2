-- Step 2: load listings and landmarks into PostgreSQL.
-- Runs once, on the postgres service's first start with an empty database. Every column is TEXT:
-- the source system holds the data as delivered, and Step 4 sets the real types.

CREATE TABLE listings (id TEXT, name TEXT, host_id TEXT, host_profile_id TEXT, host_name TEXT, neighbourhood_group TEXT, neighbourhood TEXT, latitude TEXT, longitude TEXT, room_type TEXT, price TEXT, minimum_nights TEXT, number_of_reviews TEXT, last_review TEXT, reviews_per_month TEXT, calculated_host_listings_count TEXT, availability_365 TEXT, number_of_reviews_ltm TEXT, license TEXT);
COPY listings FROM '/import/listings.csv' WITH (FORMAT csv, HEADER true);

CREATE TABLE landmarks (unique_id TEXT, neighborhood TEXT, common_name TEXT, status TEXT, areas_under_jurisdiction TEXT, petitioner TEXT, study_report TEXT, display_ TEXT, demolished TEXT, date_designated_1 TEXT, created_user TEXT, created_date TEXT, last_edited_user TEXT, last_edited_date TEXT, shape_length TEXT, shape_area TEXT, shape_wkt TEXT);
COPY landmarks FROM '/import/boston_landmarks_commission_blc_landmarks.csv' WITH (FORMAT csv, HEADER true);
