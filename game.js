'use strict';

(function () {
const COLS = 7;
const ROWS = 6;
const EMPTY = 0;
const PLAYER_ONE = 1;
const PLAYER_TWO = 2;

function createBoard() {
  return Array.from({ length: ROWS }, () => Array(COLS).fill(EMPTY));
}

// Create a fresh game. `firstPlayer` alternates between rematches so the
// player who went second last game starts the next one.
function createGame(firstPlayer = PLAYER_ONE) {
  return {
    board: createBoard(),
    currentPlayer: firstPlayer,
    firstPlayer,
    status: 'playing', // 'playing' | 'finished'
    winner: null, // 1 | 2 | null
    draw: false,
    winningCells: [], // [{row, col}, ...]
    moves: 0,
  };
}

function cloneBoard(board) {
  return board.map((row) => [...row]);
}

const DIRECTIONS = [
  [0, 1], // horizontal
  [1, 0], // vertical
  [1, 1], // diagonal down-right
  [1, -1], // diagonal down-left
];

function findWinningCells(board, row, col, player) {
  for (const [dr, dc] of DIRECTIONS) {
    const cells = [{ row, col }];
    for (const sign of [1, -1]) {
      let r = row + dr * sign;
      let c = col + dc * sign;
      while (r >= 0 && r < ROWS && c >= 0 && c < COLS && board[r][c] === player) {
        cells.push({ row: r, col: c });
        r += dr * sign;
        c += dc * sign;
      }
    }
    if (cells.length >= 4) return cells.slice(0, 4);
  }
  return [];
}

function isValidColumn(column) {
  return Number.isInteger(column) && column >= 0 && column < COLS;
}

// Applies a move for `player` and returns the row it landed on.
// Throws Error on any illegal move; the game is left unchanged.
function dropDisc(game, column, player) {
  if (game.status !== 'playing') throw new Error('Game is over.');
  if (player !== game.currentPlayer) throw new Error("It is not your turn.");
  if (!isValidColumn(column)) throw new Error('Column must be between 1 and 7.');
  if (game.board[0][column] !== EMPTY) throw new Error('That column is full.');

  let row = ROWS - 1;
  while (game.board[row][column] !== EMPTY) row -= 1;
  game.board[row][column] = player;
  game.moves += 1;

  const winningCells = findWinningCells(game.board, row, column, player);
  if (winningCells.length === 4) {
    game.status = 'finished';
    game.winner = player;
    game.winningCells = winningCells;
  } else if (game.moves === ROWS * COLS) {
    game.status = 'finished';
    game.draw = true;
  } else {
    game.currentPlayer = player === PLAYER_ONE ? PLAYER_TWO : PLAYER_ONE;
  }
  return row;
}

var Connect4 = {
  COLS, ROWS, EMPTY, PLAYER_ONE, PLAYER_TWO,
  createBoard, createGame, cloneBoard, dropDisc, findWinningCells, isValidColumn,
};
if (typeof module !== 'undefined' && module.exports) module.exports = Connect4;
if (typeof window !== 'undefined') window.Connect4 = Connect4;
})();
