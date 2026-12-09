/**
 * Fills each .bl-read with one tick per base.
 *
 * The sequence is the first 260 bases of phiX174 (NCBI NC_001422.1), the
 * control genome that rides along on every Illumina run.
 */
(function () {
  var bases =
    "GAGTTTTATCGCTTCCATGACGCAGAAGTTAACACTTTCGGATATTTCTGATGAGTCGAAAAATTATCTT" +
    "GATAAAGCAGGAATTACTACTGCTTGTTTACGAATTAAATCGAAGTGGACTGCTGGCGGAAAATGAGAAA" +
    "ATTCGACCTATCCTTGCGCAGCTCGAGAAGCTCTTACTTTGCGACCTTTCGCCATCAACTAACGATTCTG" +
    "TCAAAAACTGACGCGTTGGATGAGGAGAAGTGGCTTAATATGCTTGGCAC";
  function fill() {
    var strips = document.querySelectorAll(".bl-read:empty");
    for (var s = 0; s < strips.length; s++) {
      var html = "";
      for (var i = 0; i < bases.length; i++) html += '<i class="' + bases.charAt(i) + '"></i>';
      strips[s].innerHTML = html;
    }
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", fill);
  else fill();
})();
