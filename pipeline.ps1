<#
.SYNOPSIS
  P05 - Pipeline de demonstration de bout en bout (exigence F11) pour un lot de produits.

  bronze -> preparation silver -> HDFS -> MR1 puis MR2 (et MR3 en parallele)
  -> controles -> tables Iceberg -> 3 requetes SQL -> extraits pour le tableau de bord
  -> mesures de temps et de taille (exigences F10 / T09).

.EXAMPLE
  powershell -ExecutionPolicy Bypass -File .\pipeline.ps1 -Pourcentage 5
  powershell -ExecutionPolicy Bypass -File .\pipeline.ps1 -Pourcentage 20
  powershell -ExecutionPolicy Bypass -File .\pipeline.ps1 -Pourcentage 100

  Journaux du run   : preuves\runs\<lot>_<date>\
  Mesures cumulees  : preuves\mesures.csv
#>
param(
    [ValidateSet(5, 20, 100)][int]$Pourcentage = 5,
    [switch]$Reprepare,          # force une nouvelle preparation silver meme si le lot existe deja
    [int]$MinTf = 2,             # seuil de support : occurrences minimales du terme dans le produit
    [int]$MinDf = 3,             # seuil de support : nombre minimal de produits contenant le terme
    [int]$MinAvis = 20           # seuil d'interpretation d'un produit (requete Q3)
)

$ErrorActionPreference = 'Continue'
Set-Location $PSScriptRoot
$SurWindows = ($env:OS -eq 'Windows_NT')
$Py = if ($SurWindows) { 'py' } else { 'python3' }

$Stamp   = Get-Date -Format 'yyyyMMdd-HHmmss'
$Lot     = "lot${Pourcentage}pct"
$GoldRun = "${Lot}_$Stamp"
$Jar     = '/projet/p05-mapreduce/target/p05-mapreduce.jar'
$LogDir  = Join-Path $PSScriptRoot "preuves\runs\$GoldRun"
New-Item -ItemType Directory -Force -Path $LogDir | Out-Null
$Journal = Join-Path $LogDir 'pipeline.log'
$Controles = New-Object System.Collections.ArrayList

function Ecrire([string]$msg) {
    $ligne = '[{0}] {1}' -f (Get-Date -Format 'HH:mm:ss'), $msg
    Write-Host $ligne
    Add-Content -Path $Journal -Value $ligne -Encoding UTF8
}

function Executer([string]$nom, [string]$commande, [switch]$StdoutSeul) {
    # Lance une commande externe ; sortie complete dans <run>\<nom>.log ; renvoie code et duree.
    $log = Join-Path $LogDir "$nom.log"
    $err = Join-Path $LogDir "$nom.err.log"
    Add-Content -Path (Join-Path $LogDir 'commandes.txt') -Value "[$nom] $commande" -Encoding UTF8
    $redir = if ($StdoutSeul) { "> `"$log`" 2> `"$err`"" } else { "> `"$log`" 2>&1" }
    $t0 = Get-Date
    if ($SurWindows) { cmd /c "$commande $redir" } else { bash -c "$commande $redir" }
    $code = $LASTEXITCODE
    $sec = [math]::Round(((Get-Date) - $t0).TotalSeconds, 1)
    return [pscustomobject]@{ Code = $code; Secondes = $sec; Log = $log }
}

function LancerEnFond([string]$nom, [string]$commande) {
    $log = Join-Path $LogDir "$nom.log"
    Add-Content -Path (Join-Path $LogDir 'commandes.txt') -Value "[$nom] (en parallele) $commande" -Encoding UTF8
    if ($SurWindows) {
        $p = Start-Process -FilePath 'cmd' -ArgumentList "/c $commande > `"$log`" 2>&1" -PassThru -NoNewWindow
    } else {
        $p = Start-Process -FilePath 'bash' -ArgumentList "-c `"$commande > '$log' 2>&1`"" -PassThru
    }
    $null = $p.Handle   # garde le handle : sinon ExitCode peut rester vide sous Windows PowerShell
    return [pscustomobject]@{ Process = $p; Log = $log }
}

function Arreter([string]$msg) {
    Ecrire "ECHEC : $msg"
    Ecrire "Journaux : $LogDir"
    exit 1
}

function Valeur([string]$log, [string]$libelle) {
    # Lit la valeur d'une ligne "Libelle    : valeur" du bilan d'un job.
    $m = Select-String -Path $log -Pattern ('^' + [regex]::Escape($libelle) + '\s*:\s*(.+)$') | Select-Object -Last 1
    if ($m) { return $m.Matches[0].Groups[1].Value.Trim() }
    return $null
}

function Nombre($texte) {
    if ($null -eq $texte) { return $null }
    $t = ($texte -replace '[^0-9.]', '')
    if ($t -eq '') { return $null }
    return [double]::Parse($t, [System.Globalization.CultureInfo]::InvariantCulture)
}

function Verifier([string]$controle, $obtenu, $attendu) {
    $ok = ("$obtenu" -eq "$attendu")
    $etat = if ($ok) { 'OK' } else { 'KO' }
    [void]$Controles.Add([pscustomobject]@{ Controle = $controle; Obtenu = "$obtenu"; Attendu = "$attendu"; Etat = $etat })
    Ecrire ("  [{0}] {1} : obtenu {2}, attendu {3}" -f $etat, $controle, $obtenu, $attendu)
}

function TailleHdfs([string]$nom, [string]$chemin) {
    $r = Executer "taille_$nom" "docker exec namenode hdfs dfs -du -s $chemin" -StdoutSeul
    $ligne = Get-Content $r.Log | Where-Object { $_ -match '^\d' } | Select-Object -First 1
    if ($ligne) { return [long]($ligne -split '\s+')[0] }
    return $null
}

Ecrire "=== P05 : pipeline du lot $Lot ($Pourcentage % des produits), run $GoldRun ==="

# ----------------------------------------------------------------- 0. Environnement
Ecrire 'Etape 0 : demarrage du cluster (HDFS, YARN, Spark/Iceberg)'
$r = Executer 'docker_compose_up' 'docker compose up -d'
if ($r.Code -ne 0) { Arreter 'docker compose up a echoue (Docker Desktop est-il demarre ?)' }
$pret = $false
for ($i = 0; $i -lt 30; $i++) {
    $r = Executer 'hdfs_safemode' 'docker exec namenode hdfs dfsadmin -safemode get'
    if ((Get-Content $r.Log -Raw) -match 'Safe mode is OFF') { $pret = $true; break }
    Start-Sleep -Seconds 5
}
if (-not $pret) { Arreter 'HDFS reste en safe mode' }
Ecrire '  HDFS pret.'

Ecrire 'Etape 0 bis : compilation des jobs Java (Maven dans Docker)'
$r = Executer 'compilation_maven' "docker run --rm -v `"$PSScriptRoot\p05-mapreduce:/app`" -v p05-maven:/root/.m2 -w /app maven:3.9-eclipse-temurin-11 mvn -q package"
if ($r.Code -ne 0 -or -not (Test-Path 'p05-mapreduce\target\p05-mapreduce.jar')) { Arreter 'compilation Maven' }
Ecrire "  jar compile en $($r.Secondes) s."

# ----------------------------------------------------------------- 1. Bronze et preparation silver
$Source = @('Appliances.jsonl.gz', 'bronze\Appliances.jsonl.gz') | Where-Object { Test-Path $_ } | Select-Object -First 1
if (-not $Source) { Arreter 'Appliances.jsonl.gz introuvable (racine du projet ou dossier bronze\)' }
$SourceConteneur = '/projet/' + ($Source -replace '\\', '/')

$SilverRun = $null
if (-not $Reprepare -and (Test-Path 'silver')) {
    $SilverRun = Get-ChildItem 'silver' -Directory -Filter "${Lot}_nlp-v1_*" | Sort-Object Name | Select-Object -Last 1 -ExpandProperty Name
}
$DureePrep = $null
if ($SilverRun) {
    Ecrire "Etape 1 : lot silver existant reutilise : $SilverRun (option -Reprepare pour le refaire)"
} else {
    Ecrire "Etape 1 : preparation silver de $Pourcentage % des produits"
    $r = Executer 'preparation_silver' "$Py preparer_silver.py $Source --pourcentage $Pourcentage"
    if ($r.Code -ne 0) { Arreter 'preparation silver' }
    $m = Select-String -Path $r.Log -Pattern 'PREPARATION TERMINEE : (\S+)' | Select-Object -Last 1
    if (-not $m) { Arreter 'identifiant du run silver introuvable' }
    $SilverRun = $m.Matches[0].Groups[1].Value
    Ecrire "  silver produit : $SilverRun en $($r.Secondes) s"
}

$CheminManifeste = "silver\$SilverRun\manifeste.json"
if (-not (Test-Path $CheminManifeste)) { Arreter "manifeste absent : $CheminManifeste" }
$Man = Get-Content $CheminManifeste -Raw | ConvertFrom-Json
$N         = [long]$Man.N_produits_avec_document_textuel
$Tokens    = [long]$Man.compteurs.total_tokens
$AvisTok   = [long]$Man.compteurs.avis_retenus_tokens
$AvisNotes = [long]$Man.compteurs.avis_retenus_notes
$Vocab     = [long]$Man.compteurs.taille_vocabulaire
$DureePrep = $Man.duree_secondes

Ecrire 'Controle du manifeste (refus d''un dataset ou d''un manifeste incoherent)'
if ([double]$Man.selection.pourcentage_produits -ne [double]$Pourcentage) { Arreter 'pourcentage du manifeste different du lot demande' }
if ($N -le 0 -or $Tokens -le 0) { Arreter 'manifeste incoherent : N ou total_tokens nul' }
if ($null -ne $Man.selection.max_lines) { Arreter 'lot prepare avec --max-lines (test partiel) : relancer avec -Reprepare' }
$Empreinte = (Get-FileHash -Algorithm SHA256 -Path $Source).Hash
if ($Empreinte -ne $Man.source.sha256) { Arreter 'le fichier source ne correspond pas a l''empreinte SHA-256 du manifeste' }
Ecrire "  manifeste valide : N = $N produits, $AvisNotes avis (notes), $AvisTok avis (tokens), $Tokens tokens"

# ----------------------------------------------------------------- 2. Ingestion HDFS
Ecrire 'Etape 2 : ingestion HDFS (bronze et silver)'
[void](Executer 'hdfs_mkdir' 'docker exec namenode hdfs dfs -mkdir -p /p05/bronze /p05/silver /p05/gold')
$r = Executer 'hdfs_test_bronze' 'docker exec namenode hdfs dfs -test -e /p05/bronze/Appliances.jsonl.gz'
if ($r.Code -ne 0) {
    $r = Executer 'hdfs_put_bronze' "docker exec namenode hdfs dfs -put $SourceConteneur /p05/bronze/"
    if ($r.Code -ne 0) { Arreter 'copie bronze dans HDFS' }
}
$r = Executer 'hdfs_test_silver' "docker exec namenode hdfs dfs -test -d /p05/silver/$SilverRun"
if ($r.Code -ne 0) {
    $r = Executer 'hdfs_put_silver' "docker exec namenode hdfs dfs -put /projet/silver/$SilverRun /p05/silver/"
    if ($r.Code -ne 0) { Arreter 'copie silver dans HDFS' }
}
Ecrire "  HDFS : /p05/bronze et /p05/silver/$SilverRun presents"

# ----------------------------------------------------------------- 3. Jobs MapReduce
$In  = "/p05/silver/$SilverRun"
$Mr1 = "/p05/gold/mr1_product_tf/$GoldRun"
$Mr2 = "/p05/gold/mr2_product_tfidf/$GoldRun"
$Mr3 = "/p05/gold/mr3_product_month/$GoldRun"

Ecrire 'Etape 3 : MR3 lance en parallele de MR1 (independants), puis MR2 apres succes de MR1'
$fond = LancerEnFond 'mr3' "docker exec namenode yarn jar $Jar p05.mr3.TendancesMensuelles $In/notes $Mr3"
$r1 = Executer 'mr1' "docker exec namenode yarn jar $Jar p05.mr1.FrequencesProduitTerme $In/tokens $Mr1"
if ($r1.Code -ne 0) { $fond.Process.WaitForExit(); Arreter 'MR1' }
Ecrire "  MR1 termine ($(Valeur $r1.Log 'Duree'))"

$r2 = Executer 'mr2' "docker exec namenode yarn jar $Jar p05.mr2.TfIdfProduit -D p05.N=$N $Mr1 $Mr2"
if ($r2.Code -ne 0) { $fond.Process.WaitForExit(); Arreter 'MR2' }
Ecrire "  MR2 termine ($(Valeur $r2.Log 'Duree'))"

$fond.Process.WaitForExit()
if (($fond.Process.ExitCode -ne 0) -and ((Valeur $fond.Log 'Statut') -ne 'SUCCES')) { Arreter 'MR3' }
Ecrire "  MR3 termine ($(Valeur $fond.Log 'Duree'))"

Ecrire 'Controles des jobs (valeurs attendues lues dans le manifeste)'
Verifier 'MR1 avis lus = avis_retenus_tokens'         (Valeur $r1.Log 'Avis lus') $AvisTok
Verifier 'MR1 tokens emis = total_tokens'             (Valeur $r1.Log 'Tokens emis (Map)') $Tokens
Verifier 'MR1 lignes malformees'                      (Valeur $r1.Log 'Lignes malformees') 0
Verifier 'MR2 lignes lues = couples MR1'              (Valeur $r2.Log 'Lignes MR1 lues') (Valeur $r1.Log 'Couples produit-terme')
Verifier 'MR2 termes distincts = vocabulaire'         (Valeur $r2.Log 'Termes distincts') $Vocab
Verifier 'MR2 df > N'                                 (Valeur $r2.Log 'df > N (doit etre 0)') 0
Verifier 'MR2 TF-IDF NaN/infini'                      (Valeur $r2.Log 'TF-IDF NaN/infini') 0
Verifier 'MR3 avis agreges = avis_retenus_notes'      (Valeur $fond.Log 'Avis agreges') $AvisNotes
Verifier 'MR3 incoherences de classes'                (Valeur $fond.Log 'Incoherences classes') 0
Verifier 'MR3 moyennes hors [1,5]'                    (Valeur $fond.Log 'Moyennes hors [1,5]') 0

$T1 = TailleHdfs 'mr1' $Mr1; $T2 = TailleHdfs 'mr2' $Mr2; $T3 = TailleHdfs 'mr3' $Mr3

# ----------------------------------------------------------------- 4. Lakehouse Iceberg
Ecrire 'Etape 4 : chargement des tables Iceberg (Spark SQL, integration uniquement)'
$Sql = 'docker exec spark /opt/spark/bin/spark-sql'
$ri = Executer 'iceberg_chargement' "$Sql -d lot=$Lot -d silver_run=$SilverRun -d gold_run=$GoldRun -f /projet/lakehouse/charger_iceberg.sql"
if ($ri.Code -ne 0) { Arreter 'chargement Iceberg' }
foreach ($table in @('silver.reviews_clean', 'gold.product_terms', 'gold.product_month_metrics', 'gold.products (avis agreges)')) {
    $ligne = Get-Content $ri.Log | Where-Object { $_ -like "$table`t*" } | Select-Object -Last 1
    if ($ligne) {
        $c = $ligne -split "`t"
        Verifier "Iceberg $table : lignes table = lignes source" $c[1] $c[2]
    } else {
        Verifier "Iceberg $table : ligne de controle presente" 'absente' 'presente'
    }
}

Ecrire 'Etape 5 : requetes SQL (Top-K, tendance, themes x notation, snapshots)'
$rq = Executer 'iceberg_requetes' "$Sql -d lot=$Lot -d min_tf=$MinTf -d min_df=$MinDf -d min_avis=$MinAvis -f /projet/lakehouse/requetes.sql"
if ($rq.Code -ne 0) { Arreter 'requetes SQL' }
Ecrire "  resultats : $($rq.Log)"

Ecrire 'Etape 6 : extraits pour le tableau de bord'
$re = Executer 'iceberg_export' "$Sql -d lot=$Lot -d min_tf=$MinTf -d min_df=$MinDf -f /projet/lakehouse/exporter_restitution.sql"
if ($re.Code -ne 0 -or -not (Test-Path "restitution\$Lot\products")) { Arreter 'export de restitution' }
Ecrire "  extraits ecrits dans restitution\$Lot\"

# ----------------------------------------------------------------- 7. Mesures et resume
$Mesures = Join-Path $PSScriptRoot 'preuves\mesures.csv'
if (-not (Test-Path $Mesures)) {
    Add-Content -Path $Mesures -Encoding UTF8 -Value 'date;lot;run_gold;run_silver;avis_notes;avis_tokens;produits_N;tokens;prep_s;mr1_s;mr2_s;mr3_s;iceberg_chargement_s;mr1_octets;mr2_octets;mr3_octets;controles_ok'
}
$NbOk = @($Controles | Where-Object { $_.Etat -eq 'OK' }).Count
$ligneMesure = @(
    (Get-Date -Format 'yyyy-MM-dd HH:mm'), $Lot, $GoldRun, $SilverRun, $AvisNotes, $AvisTok, $N, $Tokens,
    $DureePrep, (Nombre (Valeur $r1.Log 'Duree')), (Nombre (Valeur $r2.Log 'Duree')), (Nombre (Valeur $fond.Log 'Duree')),
    $ri.Secondes, $T1, $T2, $T3, "$NbOk/$($Controles.Count)"
) -join ';'
Add-Content -Path $Mesures -Encoding UTF8 -Value $ligneMesure

$Resume = Join-Path $LogDir 'resume.txt'
$Controles | Format-Table -AutoSize | Out-String -Width 200 | Set-Content -Path $Resume -Encoding UTF8
Add-Content -Path $Resume -Encoding UTF8 -Value "Mesures : $ligneMesure"

Ecrire '=== Resume ==='
Ecrire "  Controles OK : $NbOk / $($Controles.Count)"
Ecrire ("  Temps (s) : preparation {0} | MR1 {1} | MR2 {2} | MR3 {3} | Iceberg {4}" -f $DureePrep, (Nombre (Valeur $r1.Log 'Duree')), (Nombre (Valeur $r2.Log 'Duree')), (Nombre (Valeur $fond.Log 'Duree')), $ri.Secondes)
Ecrire ("  Tailles HDFS (octets) : MR1 {0} | MR2 {1} | MR3 {2}" -f $T1, $T2, $T3)
Ecrire "  Journaux : $LogDir"
Ecrire "  Tableau de bord : py -m streamlit run restitution\app.py"
if ($NbOk -ne $Controles.Count) { Ecrire 'ATTENTION : au moins un controle KO, voir resume.txt'; exit 2 }
exit 0
