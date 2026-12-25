-- count
SELECT COUNT(*) FROM hits;
-- count_filter
SELECT COUNT(*) FROM hits WHERE "SearchPhrase" <> '';
-- sums
SELECT SUM("WatchID" % 1000), MIN("EventTime"), MAX("EventTime"), COUNT(*) FROM hits;
-- distinct
SELECT COUNT(DISTINCT "UserID") FROM hits;
-- point
SELECT "EventTime", "WatchID", "URL" FROM hits WHERE "UserID" = 62 ORDER BY "EventTime", "WatchID", "URL";
-- range
SELECT "UserID", "URL" FROM hits WHERE "SearchPhrase" = 'google' AND "EventTime" >= 1376636800 AND "EventTime" < 1376686800;
-- like
SELECT COUNT(*) FROM hits WHERE "URL" LIKE '%google%';
-- like_group
SELECT "SearchPhrase", MIN("URL"), COUNT(*) AS c FROM hits WHERE "URL" LIKE '%search%' AND "SearchPhrase" <> '' GROUP BY "SearchPhrase" ORDER BY c DESC, "SearchPhrase" LIMIT 10;
-- users
SELECT "UserID", COUNT(*) AS c FROM hits GROUP BY "UserID" ORDER BY c DESC, "UserID" LIMIT 10;
-- users_phrases
SELECT "UserID", "SearchPhrase", COUNT(*) AS c FROM hits GROUP BY "UserID", "SearchPhrase" ORDER BY c DESC, "UserID", "SearchPhrase" LIMIT 10;
-- minutes
SELECT "UserID", ("EventTime" / 60) % 60 AS m, "SearchPhrase", COUNT(*) AS c FROM hits GROUP BY "UserID", m, "SearchPhrase" ORDER BY c DESC, "UserID", m, "SearchPhrase" LIMIT 10;
-- top_time
SELECT "SearchPhrase", "EventTime", "WatchID" FROM hits WHERE "SearchPhrase" <> '' ORDER BY "EventTime", "WatchID", "SearchPhrase" LIMIT 10;
-- top_wide
SELECT * FROM hits WHERE "URL" LIKE '%google%' ORDER BY "EventTime" DESC, "WatchID", "URL" LIMIT 10;
-- top_watch
SELECT "WatchID", "UserID" FROM hits ORDER BY "WatchID" DESC, "UserID" LIMIT 10;
-- length
SELECT "UserID" % 10 AS k, AVG(character_length("URL")) AS l, COUNT(*) AS c FROM hits WHERE "URL" <> '' GROUP BY k ORDER BY l DESC, k;
-- limit_rows
SELECT COUNT(*) FROM (SELECT "URL" FROM hits LIMIT 1000);
-- limit_filter_rows
SELECT COUNT(*) FROM (SELECT "URL" FROM hits WHERE "SearchPhrase" <> '' LIMIT 1000);
-- join
SELECT COUNT(*), SUM(a."WatchID" % 1000) FROM hits a JOIN (SELECT DISTINCT "UserID" FROM hits WHERE "EventTime" < 1372637000) b ON a."UserID" = b."UserID";
