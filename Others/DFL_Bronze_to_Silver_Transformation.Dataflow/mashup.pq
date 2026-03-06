[StagingDefinition = [Kind = "FastCopy"]]
section Section1;
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "wind_power_DataDestination", IsNewTarget = true], Settings = [Kind = "Automatic", TypeSettings = [Kind = "Table"]]]}]
shared wind_power = let
  Source = Lakehouse.Contents(null),
  Navigation = Source{[workspaceId = "ddf0f67c-dda4-48df-8e5c-ee516c1a2026"]}[Data],
  #"Navigation 1" = Navigation{[lakehouseId = "5472cb11-28fe-4cb2-b175-52c5095e2c5d"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Id = "wind_power", ItemKind = "Table"]}[Data],
  #"Rounded off" = Table.TransformColumns(#"Navigation 2", {{"production_id", each Number.Round(_, 2), type number}, {"wind_speed", each Number.Round(_, 2), type number}, {"energy_produced", each Number.Round(_, 2), type number}}),
  #"Inserted day" = Table.AddColumn(#"Rounded off", "Day", each Date.Day([date]), type nullable number),
  #"Renamed columns" = Table.RenameColumns(#"Inserted day", {{"Day", "day"}}),
  #"Inserted month" = Table.AddColumn(#"Renamed columns", "Month", each Date.Month([date]), type nullable number),
  #"Renamed columns 1" = Table.RenameColumns(#"Inserted month", {{"Month", "month"}}),
  #"Inserted quarter" = Table.AddColumn(#"Renamed columns 1", "Quarter", each Date.QuarterOfYear([date]), type nullable number),
  #"Renamed columns 2" = Table.RenameColumns(#"Inserted quarter", {{"Quarter", "quarter"}}),
  #"Inserted year" = Table.AddColumn(#"Renamed columns 2", "Year", each Date.Year([date]), type nullable number),
  #"Renamed columns 3" = Table.RenameColumns(#"Inserted year", {{"Year", "year"}}),
  #"Changed column type" = Table.TransformColumnTypes(#"Renamed columns 3", {{"day", Int64.Type}, {"month", Int64.Type}, {"quarter", Int64.Type}, {"year", Int64.Type}}),
  #"Replaced value" = Table.ReplaceValue(#"Changed column type", "-", ":", Replacer.ReplaceText, {"time"}),
  #"Duplicated column" = Table.DuplicateColumn(#"Replaced value", "time", "time - Copy"),
  #"Split column by delimiter" = Table.SplitColumn(#"Duplicated column", "time - Copy", Splitter.SplitTextByDelimiter(":"), {"time - Copy.1", "time - Copy.2", "time - Copy.3"}),
  #"Changed column type 1" = Table.TransformColumnTypes(#"Split column by delimiter", {{"time - Copy.1", Int64.Type}, {"time - Copy.2", Int64.Type}, {"time - Copy.3", Int64.Type}}),
  #"Renamed columns 4" = Table.RenameColumns(#"Changed column type 1", {{"time - Copy.1", "hour_of_day"}, {"time - Copy.2", "minute_of_hour"}, {"time - Copy.3", "second_of_minute"}}),
  #"Added custom" = Table.AddColumn(#"Renamed columns 4", "time_period", each if[hour_of_day] >= 5 and [hour_of_day] < 12 then
"Morning"
else if [hour_of_day] >= 12 and [hour_of_day] < 17 then "Afternoon"
else if  [hour_of_day] >= 17 and [hour_of_day] < 21 then "Evening"
else "Night"),
  #"Changed column type 2" = Table.TransformColumnTypes(#"Added custom", {{"production_id", Int64.Type}})
in
  #"Changed column type 2";
shared wind_power_DataDestination = let
  Pattern = Lakehouse.Contents([HierarchicalNavigation = null, CreateNavigationProperties = false, EnableFolding = false]),
  Navigation_1 = Pattern{[workspaceId = "ddf0f67c-dda4-48df-8e5c-ee516c1a2026"]}[Data],
  Navigation_2 = Navigation_1{[lakehouseId = "65eeadca-3a0c-4b76-a143-d0ed0a60263f"]}[Data],
  TableNavigation = Navigation_2{[Id = "wind_power", ItemKind = "Table"]}?[Data]?
in
  TableNavigation;
