-- New / lost / changed matches against the snapshot taken before today's run.
-- Usage: sqlite3 -readonly -cmd "ATTACH '<snapshot>' AS o" <swissdamed_migel.db> < scripts/review_diff.sql
-- (the details DB is attached from ~/swissdamed2sqlite/db by scripts/daily_migel.sh as d)
.mode list
.separator " | "
CREATE TEMP TABLE n AS SELECT * FROM main.swissdamed GROUP BY udiDiCode;
CREATE TEMP TABLE p AS SELECT udiDiCode c, migel_code m, companyName co, deviceName dn FROM o.swissdamed GROUP BY 1;
CREATE INDEX temp.pi ON p(c); CREATE INDEX temp.ni ON n(udiDiCode);
.print == counts: rows now | rows before | codes now
SELECT (SELECT count(*) FROM main.swissdamed),(SELECT count(*) FROM o.swissdamed),(SELECT count(DISTINCT migel_code) FROM n);
.print == lost: company | code | device | rows
SELECT co,m,dn,count(*) FROM p WHERE c NOT IN (SELECT udiDiCode FROM n) GROUP BY 1,2,3;
.print == changed: company | old | new | device | rows
SELECT co,m,n.migel_code,dn,count(*) FROM p JOIN n ON n.udiDiCode=c WHERE m<>n.migel_code GROUP BY 1,2,3,4;
.print == new: company | code | position | device | model | EMDN | trade name | description | rows | example
SELECT n.companyName,n.migel_code,substr(n.migel_bezeichnung,1,60),n.deviceName,substr(n.modelName,1,60),
  x.emdnCode||' '||x.emdnTerm,
  min(substr(coalesce(nullif(n.tradeName_DE,''),nullif(n.tradeName_EN,''),n.tradeName_ANY),1,90)),
  min(substr(x.additionalDescription,1,90)),count(*),min(n.udiDiCode)
FROM n LEFT JOIN d.udi_details x ON x.udiDiCode=n.udiDiCode
WHERE n.udiDiCode NOT IN (SELECT c FROM p) GROUP BY 1,2,4,5,6 ORDER BY 1,2;
.print == watch codes (CGM sensors, infusion set, transfer set)
SELECT migel_code,companyName,count(*) FROM n WHERE migel_code GLOB '21.07.02*' OR migel_code GLOB '99.30.06.02*' OR migel_code GLOB '03.07.09.20*' GROUP BY 1,2;
.print == ch. 23 (Massorthesen)
SELECT companyName,count(*) FROM n WHERE migel_code LIKE '23.%' GROUP BY 1;
