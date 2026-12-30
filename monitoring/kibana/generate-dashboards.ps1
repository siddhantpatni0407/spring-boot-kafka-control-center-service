# Regenerates dashboards.ndjson (Kibana saved objects) for the producer and consumer log dashboards.
# Usage (from the project root):  powershell -File monitoring/kibana/generate-dashboards.ps1
# The docker-compose service "kibana-setup" imports the generated file, you only run this after changing it.

$dataViewId = 'kafka-demo-logs'
$out = Join-Path $PSScriptRoot 'dashboards.ndjson'

function J($o) { ($o | ConvertTo-Json -Depth 30 -Compress) }

function Col-Count($label, $filter) {
    $c = [ordered]@{
        label = $label; dataType = 'number'; operationType = 'count'; isBucketed = $false
        scale = 'ratio'; sourceField = '___records___'; params = @{ emptyAsNull = $true }
    }
    if ($filter) { $c.filter = @{ query = $filter; language = 'kuery' } }
    $c
}

function Lens($id, $title, $type, $visualization, $columns, $order, $kql) {
    [ordered]@{
        type = 'lens'; id = $id; coreMigrationVersion = '8.8.0'; typeMigrationVersion = '8.9.0'
        attributes = [ordered]@{
            title = $title; description = ''; visualizationType = $type
            state = [ordered]@{
                visualization = $visualization
                query = @{ query = $kql; language = 'kuery' }
                filters = @()
                datasourceStates = @{ formBased = @{ layers = @{ l1 = [ordered]@{
                    columns = $columns; columnOrder = $order; incompleteColumns = @{} } } } }
            }
        }
        references = @(@{ type = 'index-pattern'; id = $dataViewId; name = 'indexpattern-datasource-layer-l1' })
    }
}

function Metric-Lens($id, $title, $kql, $label, $filter) {
    Lens $id $title 'lnsMetric' @{ layerId = 'l1'; layerType = 'data'; metricAccessor = 'c-count' } `
        @{ 'c-count' = (Col-Count $label $filter) } @('c-count') $kql
}

function Histogram-Lens($id, $title, $kql) {
    $cols = [ordered]@{
        'c-date' = [ordered]@{ label = '@timestamp'; dataType = 'date'; operationType = 'date_histogram'; sourceField = '@timestamp'
            isBucketed = $true; scale = 'interval'; params = @{ interval = 'auto'; includeEmptyIntervals = $true; dropPartials = $false } }
        'c-level' = [ordered]@{ label = 'Top values of level'; dataType = 'string'; operationType = 'terms'; sourceField = 'level'
            isBucketed = $true; scale = 'ordinal'
            params = [ordered]@{ size = 5; orderBy = @{ type = 'column'; columnId = 'c-count' }; orderDirection = 'desc'
                otherBucket = $true; missingBucket = $false; parentFormat = @{ id = 'terms' } } }
        'c-count' = (Col-Count 'Log lines' $null)
    }
    $vis = [ordered]@{
        legend = @{ isVisible = $true; position = 'right' }; valueLabels = 'hide'; fittingFunction = 'None'
        axisTitlesVisibilitySettings = @{ x = $false; yLeft = $true; yRight = $true }
        tickLabelsVisibilitySettings = @{ x = $true; yLeft = $true; yRight = $true }
        labelsOrientation = @{ x = 0; yLeft = 0; yRight = 0 }
        gridlinesVisibilitySettings = @{ x = $true; yLeft = $true; yRight = $true }
        preferredSeriesType = 'bar_stacked'
        layers = @(@{ layerId = 'l1'; layerType = 'data'; seriesType = 'bar_stacked'; accessors = @('c-count')
            xAccessor = 'c-date'; splitAccessor = 'c-level' })
    }
    Lens $id $title 'lnsXY' $vis $cols @('c-date', 'c-level', 'c-count') $kql
}

function Donut-Lens($id, $title, $kql) {
    $cols = [ordered]@{
        'c-level' = [ordered]@{ label = 'Top values of level'; dataType = 'string'; operationType = 'terms'; sourceField = 'level'
            isBucketed = $true; scale = 'ordinal'
            params = [ordered]@{ size = 5; orderBy = @{ type = 'column'; columnId = 'c-count' }; orderDirection = 'desc'
                otherBucket = $true; missingBucket = $false; parentFormat = @{ id = 'terms' } } }
        'c-count' = (Col-Count 'Log lines' $null)
    }
    $vis = [ordered]@{ shape = 'donut'; layers = @(@{ layerId = 'l1'; layerType = 'data'; primaryGroups = @('c-level')
        metrics = @('c-count'); numberDisplay = 'percent'; categoryDisplay = 'default'; legendDisplay = 'default'; nestedLegend = $false }) }
    Lens $id $title 'lnsPie' $vis $cols @('c-level', 'c-count') $kql
}

function Search-Object($id, $title, $kql) {
    $src = [ordered]@{ query = @{ query = $kql; language = 'kuery' }; filter = @()
        indexRefName = 'kibanaSavedObjectMeta.searchSourceJSON.index' }
    [ordered]@{
        type = 'search'; id = $id; coreMigrationVersion = '8.8.0'; typeMigrationVersion = '10.5.0'
        attributes = [ordered]@{
            title = $title; description = ''
            columns = @('level', 'logger_name', 'message')
            sort = @(, @('@timestamp', 'desc')); grid = @{}; hideChart = $true
            kibanaSavedObjectMeta = @{ searchSourceJSON = (J $src) }
        }
        references = @(@{ name = 'kibanaSavedObjectMeta.searchSourceJSON.index'; type = 'index-pattern'; id = $dataViewId })
    }
}

function Dashboard-Object($key, $service, $title) {
    $kql = "container.name : `"$service`""
    $objs = @(
        (Metric-Lens "$key-total" "${title}: total log lines" $kql 'Total log lines' $null),
        (Metric-Lens "$key-errors" "${title}: errors" $kql 'Errors' 'level : "ERROR"'),
        (Metric-Lens "$key-warnings" "${title}: warnings" $kql 'Warnings' 'level : "WARN"'),
        (Histogram-Lens "$key-histogram" "${title}: logs over time by level" $kql),
        (Donut-Lens "$key-levels" "${title}: log levels" $kql),
        (Search-Object "$key-logs" "${title}: logs" $kql)
    )
    # panel: index, type, x, y, w, h
    $layout = @(
        @('p1', 'lens', "$key-total", 0, 0, 16, 8), @('p2', 'lens', "$key-errors", 16, 0, 16, 8), @('p3', 'lens', "$key-warnings", 32, 0, 16, 8),
        @('p4', 'lens', "$key-histogram", 0, 8, 32, 14), @('p5', 'lens', "$key-levels", 32, 8, 16, 14),
        @('p6', 'search', "$key-logs", 0, 22, 48, 24)
    )
    $panels = @(); $refs = @()
    foreach ($p in $layout) {
        $panels += [ordered]@{
            version = '8.17.4'; type = $p[1]; panelIndex = $p[0]; panelRefName = "panel_$($p[0])"
            gridData = [ordered]@{ x = $p[3]; y = $p[4]; w = $p[5]; h = $p[6]; i = $p[0] }
            embeddableConfig = @{}
        }
        $refs += @{ name = "panel_$($p[0])"; type = $p[1]; id = $p[2] }
    }
    $dash = [ordered]@{
        type = 'dashboard'; id = "$key-dashboard"; coreMigrationVersion = '8.8.0'; typeMigrationVersion = '10.2.0'
        attributes = [ordered]@{
            title = $title; description = "Application logs of $service (source: Filebeat -> Elasticsearch)."
            panelsJSON = (J $panels)
            optionsJSON = (J @{ useMargins = $true; syncColors = $false; syncCursor = $true; syncTooltips = $false; hidePanelTitles = $false })
            timeRestore = $true; timeFrom = 'now-1h'; timeTo = 'now'
            refreshInterval = @{ pause = $false; value = 10000 }
            kibanaSavedObjectMeta = @{ searchSourceJSON = (J @{ query = @{ query = ''; language = 'kuery' }; filter = @() }) }
        }
        references = $refs
    }
    $objs + $dash
}

$all = @()
$all += Dashboard-Object 'producer' 'kafka-producer-service' 'kafka-producer-service'
$all += Dashboard-Object 'consumer' 'kafka-consumer-service' 'kafka-consumer-service'

$lines = $all | ForEach-Object { J $_ }
[IO.File]::WriteAllText($out, (($lines -join "`n") + "`n"), (New-Object Text.UTF8Encoding $false))
"Wrote $($all.Count) saved objects to $out"
