# TitleRush

Film- og TV-quiz på norsk der sjeldne svar gir flest poeng. Ti tilfeldige «Nevn en …»-spørsmål, 25 sekunder per spørsmål, og en pikselfigur som går bortover boulevarden etter hvert som poengene øker.

- Alt ligger i `index.html` (spillet og spørsmålene) og `peer-room.js` (lobbyer).
- Lobbyer kobler spillerne direkte til hverandre (WebRTC) via den gratis PeerJS-tjenesten. Ingen konto eller server trengs.
- Siden kan legges ut med GitHub Pages: Settings → Pages → Deploy from a branch → `main` / root.
