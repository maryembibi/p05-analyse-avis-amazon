<#
.SYNOPSIS
  P05 - Tests de reference sur jeux temoins (T01 a T05, NF01, NF04).
  Compare automatiquement les sorties a des valeurs attendues calculees a la main.

  T01-T02 : preparateur sur avis_jouet.jsonl.gz (ligne JSON invalide, produit absent,
            note hors bornes, texte vide, doublon, HTML, negations, accents)
  T03     : MR1 sur tokens_jouet.tsv            -> mr1_attendu.tsv
  T04     : MR2 (N = 3) sur la sortie de MR1    -> mr2_attendu.tsv
  T05     : MR3 sur notes_jouet.tsv             -> mr3_attendu.tsv
  NF04    : relancer MR1 sur une sortie existante doit etre refuse

.EXAMPLE
  powershell -ExecutionPolicy Bypass -File .\tests_jouets.ps1
  (le cluster doit etre demarre et le jar compile : lancer pipeline.ps1 une fois avant)
#>
$ErrorActionPreference = 'Continue'
Set-Location $PSScriptRoot
$SurWindows = ($env:OS -eq 'Windows_NT')
$Py = if ($SurWindows) { 'py' } else { 'python3' }
$Stamp = Get-Date -Format 'yyyyMMdd-HHmmss'
$Jar = '/projet/p05-mapreduce/target/p05-mapreduce.jar'
$Dt = Join-Path 'p05-mapreduce' 'donnees-test'
$Hdfs = "/p05/test/run_$Stamp"
$LogDir = Join-Path $PSScriptRoot "preuves\tests\$Stamp"
New-Item -ItemType Directory -Force -Path $LogDir | Out-Null
$Resultats = New-Object System.Collections.ArrayList

function Executer([string]$nom, [string]$commande, [switch]$StdoutSeul) {
    $log = Join-Path $LogDir "$nom.log"
    $redir = if ($StdoutSeul) { "> `"$log`" 2> `"$log.err`"" } else { "> `"$log`" 2>&1" }
    if ($SurWindows) { cmd /c "$commande $redir" } else { bash -c "$commande $redir" }
    return [pscustomobject]@{ Code = $LASTEXITCODE; Log = $log }
}

function Resultat([string]$test, [bool]$ok, [string]$detail) {
    $etat = if ($ok) { 'REUSSI' } else { 'ECHEC' }
    [void]$Resultats.Add([pscustomobject]@{ Test = $test; Etat = $etat; Detail = $detail })
    Write-Host ("[{0}] {1} - {2}" -f $etat, $test, $detail)
}

function Comparer([string]$test, [string]$obtenuFichier, [string]$attenduFichier) {
    $obtenu = @(Get-Content $obtenuFichier | Where-Object { $_ -ne '' })
    $attendu = @(Get-Content $attenduFichier | Where-Object { $_ -ne '' })
    $diff = Compare-Object -ReferenceObject $attendu -DifferenceObject $obtenu -CaseSensitive
    if (-not $diff) {
        Resultat $test $true "$($obtenu.Count) lignes identiques a $(Split-Path $attenduFichier -Leaf)"
    } else {
        Resultat $test $false "$(@($diff).Count) differences avec $(Split-Path $attenduFichier -Leaf)"
        $diff | Out-String | Add-Content -Path (Join-Path $LogDir "$test.diff.txt") -Encoding UTF8
    }
}

Write-Host "=== P05 : tests de reference ($Stamp) ==="

# ---------------------------------------------------------------- T01 / T02 : preparateur
$sortie = Join-Path $LogDir 'silver'
$r = Executer 'T01_preparation' "$Py preparer_silver.py $(Join-Path $Dt 'avis_jouet.jsonl.gz') --pourcentage 100 --sortie `"$sortie`" --run-id jouet"
$man = Get-Content (Join-Path $sortie (Join-Path 'jouet' 'manifeste.json')) -Raw | ConvertFrom-Json
$c = $man.compteurs
$okT01 = ($r.Code -eq 0) -and ($c.lignes_lues -eq 9) -and ($c.rejetes -eq 4) -and ($c.doublons -eq 1) -and
         ($c.rejets_par_motif.json_invalide -eq 1) -and ($c.rejets_par_motif.parent_asin_absent -eq 1) -and
         ($c.rejets_par_motif.note_hors_1_5 -eq 1) -and ($c.rejets_par_motif.texte_vide -eq 1)
Resultat 'T01 JSONL invalide et rejets' $okT01 ("9 lignes, rejetes {0} (attendu 4), doublons {1} (attendu 1), pas de crash" -f $c.rejetes, $c.doublons)
$okT02 = ($c.avis_retenus_notes -eq 4) -and ($c.avis_retenus_tokens -eq 3) -and ($c.total_tokens -eq 12) -and ($man.N_produits_avec_document_textuel -eq 2)
Resultat 'T02 tokens - compteurs' $okT02 ("notes {0}/4, tokens {1}/3, total_tokens {2}/12, N {3}/2" -f $c.avis_retenus_notes, $c.avis_retenus_tokens, $c.total_tokens, $man.N_produits_avec_document_textuel)
Comparer 'T02 tokens - contenu' (Join-Path $sortie (Join-Path 'jouet' (Join-Path 'tokens' 'part-00000.tsv'))) (Join-Path $Dt 'prep_tokens_attendu.tsv')
Comparer 'T02 notes - contenu' (Join-Path $sortie (Join-Path 'jouet' (Join-Path 'notes' 'part-00000.tsv'))) (Join-Path $Dt 'prep_notes_attendu.tsv')

# ---------------------------------------------------------------- T03 / T04 / T05 : jobs MapReduce
[void](Executer 'hdfs_mkdir' "docker exec namenode hdfs dfs -mkdir -p $Hdfs")
[void](Executer 'hdfs_put' "docker exec namenode hdfs dfs -put /projet/p05-mapreduce/donnees-test/tokens_jouet.tsv /projet/p05-mapreduce/donnees-test/notes_jouet.tsv $Hdfs/")

$r = Executer 'T03_mr1' "docker exec namenode yarn jar $Jar p05.mr1.FrequencesProduitTerme $Hdfs/tokens_jouet.tsv $Hdfs/mr1"
$o = Executer 'T03_sortie' "docker exec namenode hdfs dfs -cat $Hdfs/mr1/part-r-*" -StdoutSeul
if ($r.Code -eq 0) { Comparer 'T03 MR1 frequences produit-terme' $o.Log (Join-Path $Dt 'mr1_attendu.tsv') } else { Resultat 'T03 MR1' $false 'job en echec' }

$r = Executer 'T04_mr2' "docker exec namenode yarn jar $Jar p05.mr2.TfIdfProduit -D p05.N=3 $Hdfs/mr1 $Hdfs/mr2"
$o = Executer 'T04_sortie' "docker exec namenode hdfs dfs -cat $Hdfs/mr2/part-r-*" -StdoutSeul
if ($r.Code -eq 0) { Comparer 'T04 MR2 df, N et TF-IDF' $o.Log (Join-Path $Dt 'mr2_attendu.tsv') } else { Resultat 'T04 MR2' $false 'job en echec' }

$r = Executer 'T05_mr3' "docker exec namenode yarn jar $Jar p05.mr3.TendancesMensuelles $Hdfs/notes_jouet.tsv $Hdfs/mr3"
$o = Executer 'T05_sortie' "docker exec namenode hdfs dfs -cat $Hdfs/mr3/part-r-*" -StdoutSeul
if ($r.Code -eq 0) { Comparer 'T05 MR3 effectifs et moyennes mensuels' $o.Log (Join-Path $Dt 'mr3_attendu.tsv') } else { Resultat 'T05 MR3' $false 'job en echec' }

# ---------------------------------------------------------------- NF04 : pas d'ecrasement silencieux
$r = Executer 'NF04_relance' "docker exec namenode yarn jar $Jar p05.mr1.FrequencesProduitTerme $Hdfs/tokens_jouet.tsv $Hdfs/mr1"
$refus = ($r.Code -eq 2) -and ((Get-Content $r.Log -Raw) -match 'existe deja')
Resultat 'NF04 refus d''ecraser une sortie' $refus "code retour $($r.Code) (attendu 2)"

# ---------------------------------------------------------------- Bilan
$bilan = Join-Path $LogDir 'bilan_tests.txt'
$Resultats | Format-Table -AutoSize | Out-String -Width 200 | Set-Content -Path $bilan -Encoding UTF8
$nbOk = @($Resultats | Where-Object { $_.Etat -eq 'REUSSI' }).Count
Write-Host "=== $nbOk / $($Resultats.Count) tests reussis - bilan : $bilan ==="
if ($nbOk -ne $Resultats.Count) { exit 2 }
exit 0
