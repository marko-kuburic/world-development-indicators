// IN_25_2021.js - five TRULY unoptimized aggregation pipelines (examines ALL 7.89M documents)

// 1) Average GDP per capita by income group - return top 3 countries per group (TRULY UNOPTIMIZED)
db.getCollection("indicators").aggregate([
  { $group: { _id: { country_code: "$country_code", country_name: "$country_name", indicator_code: "$indicator_code" }, values_by_year: { $push: { year: "$year", value: "$value" } } } },
  { $addFields: { 
    is_gdp: { $eq: ["$_id.indicator_code", "NY.GDP.PCAP.CD"] }, 
    filtered_values: { $filter: { input: "$values_by_year", as: "v", cond: { $and: [{ $gte: ["$$v.year", 2000] }, { $lte: ["$$v.year", 2018] }] } } }
  } },
  { $addFields: { 
    has_year_range: { $gt: [{ $size: "$filtered_values" }, 0] },
    avg_value: { $avg: "$filtered_values.value" }
  } },
  { $match: { $expr: { $and: ["$is_gdp", "$has_year_range"] } } },
  { $lookup: { from: "countries", localField: "_id.country_code", foreignField: "country_code", as: "country_info" } },
  { $project: { _id: 1, avg_gdp_per_capita: "$avg_value", country_info: { $arrayElemAt: ["$country_info", 0] } } },
  { $match: { "country_info.income_group": { $not: { $type: "double" } }, "country_info.region": { $not: { $type: "double" } } } },
  { $sort: { "country_info.income_group": 1, "_id.country_name": 1 } },
  { $group: { _id: "$country_info.income_group", countries: { $push: { country_name: "$_id.country_name", avg_gdp_per_capita: "$avg_gdp_per_capita" } } } },
  { $unwind: "$countries" },
  { $sort: { "_id": 1, "countries.avg_gdp_per_capita": -1, "countries.country_name": 1 } },
  { $group: { _id: "$_id", countries: { $push: "$countries" } } },
  { $project: { income_group: "$_id", top_countries: { $slice: ["$countries", 3] }, _id: 0 } },
  { $sort: { income_group: 1 } }
])

// 2) CO2 emissions per capita reduction between 1990 and 2018, top country per region (TRULY UNOPTIMIZED)
db.getCollection("indicators").aggregate([
  { $group: { _id: { country_code: "$country_code", country_name: "$country_name", indicator_code: "$indicator_code" }, values_by_year: { $push: { year: "$year", value: "$value" } } } },
  { $addFields: { is_co2: { $eq: ["$_id.indicator_code", "EN.GHG.CO2.PC.CE.AR5"] }, target_years: { $filter: { input: "$values_by_year", as: "v", cond: { $in: ["$$v.year", [1990, 2018]] } } } } },
  { $match: { $expr: { $and: ["$is_co2", { $gt: [{ $size: "$target_years" }, 0] }] } } },
  { $unwind: "$target_years" },
  { $group: { _id: { country_code: "$_id.country_code", country_name: "$_id.country_name", year: "$target_years.year" }, value: { $first: "$target_years.value" } } },
  { $group: { _id: { country_code: "$_id.country_code", country_name: "$_id.country_name" }, values: { $push: { year: "$_id.year", value: "$value" } } } },
  { $project: { _id: 1, value_1990: { $max: { $map: { input: "$values", as: "v", in: { $cond: [{ $eq: ["$$v.year", 1990] }, "$$v.value", null] } } } }, value_2018: { $max: { $map: { input: "$values", as: "v", in: { $cond: [{ $eq: ["$$v.year", 2018] }, "$$v.value", null] } } } } } },
  { $match: { value_1990: { $ne: null }, value_2018: { $ne: null }, value_1990: { $ne: 0 } } },
  { $addFields: { percentage_reduction: { $multiply: [ { $divide: [ { $subtract: ["$value_1990", "$value_2018"] }, "$value_1990" ] }, 100 ] } } },
  { $lookup: { from: "countries", localField: "_id.country_code", foreignField: "country_code", as: "country_info" } },
  { $project: { _id: 1, percentage_reduction: 1, country_info: { $arrayElemAt: ["$country_info", 0] } } },
  { $match: { "country_info.region": { $not: { $type: "double" } } } },
  { $sort: { "country_info.region": 1, "percentage_reduction": -1, "_id.country_name": 1 } },
  { $group: { _id: "$country_info.region", top_country: { $first: { country_name: "$_id.country_name", percentage_reduction: "$percentage_reduction" } } } },
  { $project: { region: "$_id", top_country: "$top_country", _id: 0 } },
  { $sort: { region: 1 } }
])

// 3) Top life expectancy (max) across countries (TRULY UNOPTIMIZED)
db.getCollection("indicators").aggregate([
  { $group: { _id: { country_code: "$country_code", country_name: "$country_name", indicator_code: "$indicator_code" }, max_value: { $max: "$value" } } },
  { $addFields: { is_life_expectancy: { $eq: ["$_id.indicator_code", "SP.DYN.LE00.IN"] } } },
  { $match: { $expr: "$is_life_expectancy" } },
  { $sort: { max_value: -1, "_id.country_name": 1 } },
  { $limit: 10 },
  { $project: { _id: 0, country_name: "$_id.country_name", max_life_expectancy: { $round: ["$max_value", 2] } } }
])

// 4) Year-over-year GDP per capita growth by income group (TRULY UNOPTIMIZED)
db.getCollection("indicators").aggregate([
  { $group: { _id: { country_code: "$country_code", indicator_code: "$indicator_code" }, values_by_year: { $push: { year: "$year", value: "$value" } } } },
  { $addFields: { is_gdp: { $eq: ["$_id.indicator_code", "NY.GDP.PCAP.CD"] }, filtered_years: { $filter: { input: "$values_by_year", as: "v", cond: { $and: [{ $gte: ["$$v.year", 2000] }, { $lte: ["$$v.year", 2018] }] } } } } },
  { $match: { $expr: { $and: ["$is_gdp", { $gt: [{ $size: "$filtered_years" }, 0] }] } } },
  { $unwind: "$filtered_years" },
  { $sort: { "_id.country_code": 1, "filtered_years.year": 1 } },
  { $group: { _id: "$_id.country_code", values: { $push: { year: "$filtered_years.year", value: "$filtered_years.value" } } } },
  { $project: { values: 1 } },
  { $addFields: { yoy: { $map: { input: { $slice: ["$values", 1, { $size: "$values" }] }, as: "curr", in: { year: "$$curr.year", growth: { $cond: [ { $gt: [ { $arrayElemAt: ["$values.value", { $indexOfArray: ["$values.year", { $subtract: ["$$curr.year", 1] }] } ] }, 0 ] }, { $multiply: [ { $divide: [ { $subtract: ["$$curr.value", { $arrayElemAt: ["$values.value", { $indexOfArray: ["$values.year", { $subtract: ["$$curr.year", 1] }] } ] } ] }, { $arrayElemAt: ["$values.value", { $indexOfArray: ["$values.year", { $subtract: ["$$curr.year", 1] }] } ] } ] }, 100 ] }, null ] } } } } } },
  { $unwind: "$yoy" },
  { $match: { "yoy.growth": { $ne: null } } },
  { $lookup: { from: "countries", localField: "_id", foreignField: "country_code", as: "country_info" } },
  { $project: { yoy: 1, country_info: { $arrayElemAt: ["$country_info", 0] } } },
  { $group: { _id: { income_group: "$country_info.income_group", year: "$yoy.year" }, avg_growth: { $avg: "$yoy.growth" } } },
  { $sort: { "_id.income_group": 1, avg_growth: -1 } },
  { $group: { _id: "$_id.income_group", top_year: { $first: { year: "$_id.year", growth: "$avg_growth" } } } },
  { $project: { _id: 0, income_group: "$_id", year: "$top_year.year", growth: { $round: ["$top_year.growth", 2] } } },
  { $sort: { income_group: 1 } }
])

// 5) Top 3 countries by average female labor participation per region (TRULY UNOPTIMIZED)
db.getCollection("indicators").aggregate([
  { $group: { _id: { country_code: "$country_code", country_name: "$country_name", indicator_code: "$indicator_code" }, values_by_year: { $push: { year: "$year", value: "$value" } } } },
  { $addFields: { 
    is_female_labor: { $eq: ["$_id.indicator_code", "SL.TLF.CACT.FE.ZS"] }, 
    filtered_values: { $filter: { input: "$values_by_year", as: "v", cond: { $and: [{ $gte: ["$$v.year", 2000] }, { $lte: ["$$v.year", 2018] }] } } }
  } },
  { $addFields: { 
    has_year_range: { $gt: [{ $size: "$filtered_values" }, 0] },
    avg_value: { $avg: "$filtered_values.value" }
  } },
  { $match: { $expr: { $and: ["$is_female_labor", "$has_year_range"] } } },
  { $lookup: { from: "countries", localField: "_id.country_code", foreignField: "country_code", as: "country_info" } },
  { $project: { _id: 1, avg_female_labor: "$avg_value", country_info: { $arrayElemAt: ["$country_info", 0] } } },
  { $match: { "country_info.region": { $not: { $type: "double" } } } },
  { $group: { _id: "$country_info.region", countries: { $push: { country_name: "$_id.country_name", avg_female_labor: "$avg_female_labor" } } } },
  { $unwind: "$countries" },
  { $sort: { "_id": 1, "countries.avg_female_labor": -1, "countries.country_name": 1 } },
  { $group: { _id: "$_id", countries: { $push: "$countries" } } },
  { $project: { region: "$_id", top3_countries: { $slice: ["$countries", 3] }, _id: 0 } },
  { $sort: { region: 1 } }
])