# How an LLM works: the explanation

The single source for this text: the README links here and the notebook loads these sections by heading. Counts and results are for the notebook's default settings (seed 0).

## The core idea

The whole project is one function: **a tweet goes in, a sentiment class comes out.**

| input (a tweet) | output (one of 3 classes) |
|-----------------|---------------------------|
| "not good movie" | **negative** |
| "band practice tonight" | **neutral** |
| "i love this" | **positive** |

The function is a **transformer**, the same kind of network that sits inside ChatGPT. Here it is
tiny and pointed at an easier job: instead of predicting the next word, it picks one of three
labels. Everything runs on a plain CPU in a couple of minutes.

**First, the text becomes 32 numbers.** A model can't read text, so each tweet is turned into a list of exactly 32 token ids. This step (tokenization) is plain lookup, with nothing trained:

```text
"Not good movie!!"
   │  lowercase, cut into words, drop punctuation
["not", "good", "movie"]
   │  look up each word's id in the vocabulary
[34, 75, 237]
   │  pad with 0 up to 32
[34, 75, 237, 0, 0, 0, ... 0]     32 ids
```

- **The vocabulary** lists every word in the training tweets, most common first, so an id is just a place in that list: 34 means nothing by itself.
- **Two ids are special**: 0 is `<pad>` (filler) and 1 is `<unk>` (a word never seen in training).
- **Why always 32**: tweets differ in length, but the model needs a fixed shape. The few longer ones are cut at 32.

**Then the transformer takes over.** It is built from three parts, four layers in all, applied in order:

| part | layers | what it does to one tweet | shape in → out |
|------|--------|---------------------------|----------------|
| **embedding** | 1 | turns each of the 32 token ids into a vector of 64 numbers, and stamps its position on it | `(32)` → `(32, 64)` |
| **model** | 2 | two identical transformer **blocks**; in each, the words exchange information (attention) and are then processed one by one (MLP) | `(32, 64)` → `(32, 64)` |
| **output head** | 1 | averages the vectors of the tweet's real words (padding is ignored) into one and maps it to 3 scores, one per class | `(32, 64)` → `(3)` |

So: 1 embedding layer + 2 model layers + 1 output layer = **4 layers**. By convention only the
blocks in the middle are counted, so this is called a **two-layer transformer** (BERT's
"12 layers" ignores its embedding and head in the same way).

## From text to class

One tweet's path through the model, top to bottom. Every layer multiplies the tweet's numbers by, or adds, its own trained numbers (in **bold**); X is the tweet's `32 x 64` grid, one row per word:

| Layer | What it does | Input | Output | Formula | Real sizes | Trained numbers |
|---|---|---|---|---|---|---|
| Tokenization | Cuts the text into words and replaces each with its id, padded to 32 | text | 32 ids | look up each word's id | none | 0 |
| Embedding | Swaps each word for its own vector, its "meaning" to the model | 32 ids | 32 x 64 | X = row of **E** for each word | **E** is 22,182 x 64 | 1,419,648 |
| Position | Stamps each word with its place in the tweet, so order counts | 32 x 64 | 32 x 64 | X = X + **P** | **P** is 32 x 64 | 2,048 |
| Attention: make q, k, v | Prepares three versions of each word: what it looks for, what it offers, what it passes on | 32 x 64 | Q, K, V: 32 x 64 each | Q = X·**Wq**, K = X·**Wk**, V = X·**Wv** | each **W** is 64 x 64 | 24,960 |
| Attention: mix | Each word listens to the others and absorbs what is relevant, e.g. "good" takes in "not" | Q, K, V: 32 x 64 each | 32 x 64 | X = X + softmax(Q·Kᵀ / √d) · V · **Wo** | **Wo** is 64 x 64 | 8,320 |
| MLP | Runs 256 small checks on each word's row, such as "are good and not both here?", and changes the row when a check fires (see [What does the MLP do?](#what-does-the-mlp-do)) | 32 x 64 | 32 x 64 | X = X + GELU(X·**W1**)·**W2** | **W1** is 64 x 256, **W2** is 256 x 64 | 66,176 |
| Normalisation | Keeps the numbers in a steady range so training doesn't blow up or stall | 32 x 64 | 32 x 64 | rescale each row, then X·**g** + **s** | **g** and **s** are 64 each, used 5 times | 640 |
| Average | Squeezes all the real words into one vector for the whole tweet | 32 x 64 | 1 x 64 | t = mean of the real word rows | none | 0 |
| Output head | Turns the tweet vector into one score per class; the highest wins | 1 x 64 | 1 x 3 | scores = t·**Wh** + **b** | **Wh** is 64 x 3, **b** is 3 | 195 |
| **Total** | | **text** | **3 scores** | | | **1,521,987** |

**Everything in bold is trained**: **E**, **P**, **Wq**, **Wk**, **Wv**, **Wo**, **W1**, **W2**, **g**, **s**, **Wh** and **b** all start random or at a fixed default, and one [training loop](#training-in-a-nutshell) adjusts them together after every batch. Everything else (X, Q, K, V, the attention weights, t and the scores) is not trained; it is recalculated from them for every tweet.

The attention and MLP rows together are one block. The model runs them twice, block 1 then block 2, each time with their own numbers; the counts cover both blocks and include the small bias terms the formulas leave out. Normalisation runs before each attention, before each MLP, and once before the average.

## The notebook, step by step

0. **The core idea**: a model is a pile of numbers (parameters) arranged in layers, and training adjusts them. Example: "not good movie" goes in and three scores come out, one each for negative, neutral and positive. With the starting random numbers the three are about equal (a blind guess); training changes the ~1.5M numbers bit by bit until the right score, here negative, is the highest.
1. **The data**: 15,000 labelled tweets, split 80/10/10 into train, validation and test with the same class balance in each. Every tweet carries a label given by a person (negative, neutral or positive); that label is the ground truth the model learns from and is scored against. About 45% of the tweets are neutral, so answering "neutral" without reading the tweet is already right about 45% of the time. That is the floor: a model that scores no higher has learned nothing from the words.
2. **Tokenization**: a tweet is lowercased and cut into words, `@handles` and `#hashtags`, and each one is replaced by its integer id. "not good movie" becomes 3 ids, padded with `<pad>` to 32; words never seen in training become `<unk>`.
3. **Embeddings**: the model keeps a table with one row per word in the vocabulary: 22,182 rows of 64 numbers each (1,419,648 numbers, 93% of the whole model). Looking a word up means taking its row, so a tweet of 32 ids becomes a `32 x 64` grid. The rows start random and are learned: training moves words used alike, such as "good" and "great", toward similar rows.
4. **Positional encoding**: a second table adds a vector for "1st word", "2nd word" and so on. Without it "not good" and "good not" would look identical to the model. See [Why positions?](#why-positions).
5. **Self-attention**: every word looks at every other word in the tweet and pulls in what is relevant. In the hand-checkable example "good" gives 67% of its attention to "not" and its vector turns negative. See [What are Q, K and V?](#what-are-q-k-and-v).
6. **From one head to a whole model**: 2 attention heads plus a small MLP make a block, and 2 blocks are stacked (see [From text to class](#from-text-to-class) and [Why two blocks?](#why-two-blocks)). The word vectors of a tweet are then averaged into one vector and a final layer turns it into 3 scores (logits), one per sentiment. Two tweets are traced shape by shape, and every parameter is counted by hand.
7. **Before training**: all parameters are random, so the model guesses a tweet's sentiment right about 1 time in 3.
8. **Training**: the loop that turns the random parameters into useful ones, 8 passes over the training tweets. See [Training in a nutshell](#training-in-a-nutshell).
9. **The test set**: the 1,500 tweets held back until now give the final score: accuracy against the always-neutral baseline, precision/recall/F1 per sentiment, and a confusion matrix of which sentiments get mixed up.
10. **Recap**: each piece of jargon (parameter, layer, embedding, attention, logits, training) is mapped to the thing it was in the tweet model, and to what changes in a real LLM.

## Why positions?

Attention and averaging both ignore word order, so without positions a tweet is just a bag of words. Each word's place in the tweet (0, 1, 2, ... 31) picks a row of 64 learned numbers from a second table, and that row is added to the word's row:

| | Word table | Position table |
|---|---|---|
| Looked up by | word id | place in the tweet |
| Size | 22,182 x 64 | 32 x 64 |
| Row says | "I am *good*" | "I am 2nd" |

Example with two tweets made of the same four words, "not good, just bad" and "not bad, just good":

- **Without positions**: both are the same bag {not, good, just, bad}, so the model must give both exactly the same scores.
- **With positions**: "good" right after "not" gets a different row from "good" at the end, so attention can tell which word "not" belongs to.

**What this tiny model does with it**: in a seed-0 run the two tweets do get different scores, but both still come out negative (0.89 and 0.84). Positions make word order visible; learning to use it well usually takes more data and a bigger model.

## What are Q, K and V?

They stand for query, key and value, and every word gets one of each. They are per word, not per class: classes only appear at the very end, in the output head.

| | Stands for | The word is saying | For "good" in "not good movie" |
|---|---|---|---|
| **q** | query | "what am I looking for?" | "is anything modifying me?" |
| **k** | key | "what do I offer?" | "I'm an opinion word" |
| **v** | value | "what I pass on if you listen to me" | "positive" |

It works like a search: a word's query is compared with every word's key, and the best matches hand over their value. The last column is only intuition; in the real model q, k and v are lists of numbers that training found useful.

Two different things are called "weights" here:

- **Trained weights (Wq, Wk, Wv)**: three `64 x 64` tables that turn a word's vector into its q, k and v. Every word in every tweet uses the same three tables, and training changes them.
- **Attention weights**: one number per pair of words, saying how much the first listens to the second. They are recalculated for every tweet and never stored.

For "good" in the notebook's hand-worked example:

```text
q(good) compared with k(not), k(good), k(movie)
   → attention weights   0.67   0.16   0.16
   → new "good" = 0.67·v(not) + 0.16·v(good) + 0.16·v(movie)
```

So Q and K decide who listens to whom, and V is what gets passed on.

## What does the MLP do?

Attention only blends words: after it, the row for "good" holds some "good" and some "not", side by side. The MLP reads that one row and reacts to the **combination**. It is a list of small checks, each with an effect.

A toy row with 2 numbers, `[good, not]`, and a single check:

```text
check:   good + not - 1       (below 0 counts as 0)
effect:  good = good - 2 x check

tweet          row       check           new row
"good movie"   [1, 0]    1 + 0 - 1 = 0   [ 1, 0]    unchanged, still positive
"not good"     [1, 1]    1 + 1 - 1 = 1   [-1, 1]    good flipped to negative
```

The check fires only when both words are present, and then it flips the meaning. The real MLP does the same at a larger size:

1. **W1** holds 256 checks; each one is a weighted sum of the row's 64 numbers.
2. **GELU** is the "below 0 counts as 0" part (a smooth version of it): checks that don't fire are muted.
3. **W2** holds the effect of each check, and the effects are added to the row.

Each word's row goes through the same checks on its own, without seeing the other rows; attention has already brought in what it needs. Nobody writes the checks: training finds them, and most don't have a meaning as neat as this one.

## Why two blocks?

Both blocks have the same structure and are adjusted together to lower the same loss. What differs is what they work on:

| | Block 1 | Block 2 |
|---|---|---|
| Input | raw words + position | words already mixed by block 1 |
| Weights | its own ~50k numbers | its own ~50k numbers, separate random start |
| Can learn | direct links, e.g. "good" listens to "not" | links between those results |

Example of what two rounds make possible, with "not good movie, but great music":

- **Round 1**: "good" picks up "not" and becomes "not good". "great" picks up "music" and becomes "great music".
- **Round 2**: "but" can now weigh "not good" against "great music". In round 1 those combined meanings didn't exist yet.

**Why they don't end up identical**: they start from different random numbers and see different inputs, so the same loss pushes them in different directions. It's like two workers on an assembly line: one goal, but the second works on what the first hands over.

## Training in a nutshell

One loop updates every parameter in the model, the embedding rows included. Think of tuning a radio by ear: play a little, judge how far off it sounds, work out which way to turn each knob, turn them all a bit.

- **Start**: when the model is created, PyTorch fills almost every parameter with random numbers (the normalisation ones start at 1 and 0). The rows for "good" and "terrible" begin as unrelated noise.
- **Forward pass (guess)**: a batch of 64 tweets goes in. Each word's row is looked up, flows through the two blocks and the head, and three scores come out per tweet.
- **Loss (grade)**: the scores are compared with the true labels, giving one number for how wrong the batch was.
- **Blame (`.backward()`)**: PyTorch works out, for every parameter that was used, whether raising it would have made the loss smaller or larger.
- **Nudge**: the optimizer moves each of those parameters a small step (learning rate 0.001) in the direction that lowers the loss.
- **Repeat**: this happens for every batch, about 188 batches per pass over the 12,000 training tweets, for 8 passes. A common word like "the" is nudged in almost every one of those ~1,500 batches; a word seen once stays close to random.
- **Validation check**: after each pass the model is scored on the 1,500 validation tweets, which are never used for the nudging. When that score stops improving while the training loss keeps falling, the model has started memorising the training tweets (here after pass 4).
- **Early stopping**: a copy of the model from the best pass is kept and restored at the end.
- **Weight decay**: each nudge also pulls every parameter slightly toward zero, another brake on memorising.
