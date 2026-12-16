# Databricks notebook source
suppressMessages(library(tidyverse))
suppressMessages(library(sparklyr))
suppressMessages(library(httr))
suppressMessages(library(jsonlite))
suppressMessages(library(DBI))
suppressMessages(library(glue))
suppressMessages(library(arrow))

# COMMAND ----------

# Connect sparklyr to your spark cluster
sc <- spark_connect(method = "databricks")

# COMMAND ----------

# Read a Socrata dataset page by page. Replaces RSocrata::read.socrata, which is no longer on CRAN.
# Every package used here ships with the Databricks Runtime, so the job needs no extra libraries.
socrata_get <- function(url, params) {
  # Build the query by hand so the $ in $limit, $offset and $order is sent as is,
  # and numbers like 100000 are never written as 1e+05
  query <- paste0(names(params), "=",
                  vapply(params, function(v) URLencode(format(v, scientific = FALSE, trim = TRUE), reserved = TRUE), ""),
                  collapse = "&")
  GET(paste0(url, "?", query))
}

read_socrata <- function(url, page_size = 50000) {
  pages <- list()
  offset <- 0
  types <- NULL
  order_by <- ":id"
  repeat {
    params <- list(`$limit` = page_size, `$offset` = offset)
    if (!is.null(order_by)) params[["$order"]] <- order_by
    resp <- socrata_get(url, params)
    body <- content(resp, as = "text", encoding = "UTF-8")
    if (status_code(resp) == 400 && !is.null(order_by) && grepl(":id", body, fixed = TRUE)) {
      # Some Socrata views can't sort by :id. Start over without a sort order.
      message("Socrata refused $order=", order_by, ", so retrying without it: ", body)
      order_by <- NULL
      pages <- list()
      offset <- 0
      next
    }
    if (http_error(resp)) {
      stop("Socrata request failed (HTTP ", status_code(resp), "): ", body)
    }
    if (is.null(types)) {
      fields <- headers(resp)[["x-soda2-fields"]]
      soda_types <- headers(resp)[["x-soda2-types"]]
      types <- if (!is.null(fields) && !is.null(soda_types)) {
        setNames(fromJSON(soda_types), fromJSON(fields))
      } else {
        character(0)
      }
    }
    page <- fromJSON(body, flatten = TRUE)
    if (NROW(page) == 0) break
    pages[[length(pages) + 1]] <- page
    if (NROW(page) < page_size) break
    offset <- offset + page_size
  }
  df <- bind_rows(pages)
  # Turn Socrata timestamp and date columns into POSIXct, as read.socrata did
  date_cols <- intersect(names(types)[types %in% c("floating_timestamp", "calendar_date")], names(df))
  for (col in date_cols) {
    df[[col]] <- as.POSIXct(df[[col]], format = "%Y-%m-%dT%H:%M:%OS", tz = "UTC")
  }
  df
}

# COMMAND ----------

# Read CSV from API and manipulate before saving
message("Starting data read")
results_df <- read_socrata("https://data.kcmo.org/resource/isbe-v4d8.json")
message("Data read completed")

# COMMAND ----------

# Transforming coordinate list to individual long and lat columns and binding back to original table (dropping nulls ~ 2.2%)
results_df <- results_df %>%
select(location.coordinates) %>%
filter(location.coordinates != "NULL") %>%
mutate(location.coordinates = map(location.coordinates, set_names, c("long","lat"))) %>%
unnest_wider(col = c("location.coordinates")) %>%
cbind(results_df %>% filter(location.coordinates != "NULL") %>% select(!c(location.coordinates,location.type)))

# COMMAND ----------

# Read CSV from API and write parquet to volume
file_name = glue("/Volumes/datakc/volumes/isbe-v4d8/isbe-v4d8_{Sys.Date()}")
message("Writing parquet file")
write_parquet(results_df, file_name)
message("Parquet file written")

# COMMAND ----------

# Reading parquet to spark and cleaning data
isbev4d8_spark <- spark_read_parquet(sc, file_name)
isbev4d8_spark <- isbev4d8_spark %>%
filter(!is.na(to_date)) %>%
mutate(duration = to_date - from_date)

# COMMAND ----------

# Creating table. overwriteSchema lets column types change, e.g. date columns that RSocrata
# used to write as TIMESTAMP_NTZ now arrive as TIMESTAMP (UTC).
isbev4d8_spark %>% spark_write_table('datakc.tables.kcpd_crime_data', mode = 'overwrite',
                                     options = list(overwriteSchema = "true"))

# COMMAND ----------


