// Step 2: load the neighbourhoods into MongoDB, one document per GeoJSON feature.
// Runs once, on the mongo service's first start with an empty database.
const fc = JSON.parse(require("fs").readFileSync("/import/neighbourhoods.geojson", "utf8"));
db.getSiblingDB("p2").neighbourhoods.insertMany(fc.features);
