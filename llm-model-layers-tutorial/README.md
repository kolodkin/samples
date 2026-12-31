How an LLM Works, From the Inside
---

A hands-on Jupyter tutorial that uses a transformer for classification: a tweet goes in, and one of three sentiment classes (negative, neutral or positive) comes out. The transformer is built tiny and from scratch in PyTorch, and trained on real tweets from [`tweet_eval`](https://huggingface.co/datasets/cardiffnlp/tweet_eval).

It has three parts, four layers in all:

- **Embedding** (1 layer, steps 2 to 4): turns each of a tweet's 32 token ids into a vector of 64 numbers and stamps its position on it.
- **Model** (2 layers, steps 5 and 6): two identical transformer blocks; in each, the words exchange information (attention) and are then processed one by one (MLP).
- **Output head** (1 layer, step 6): averages the vectors of the tweet's real words (padding is ignored) into one and maps it to 3 scores, one per class.

By convention only the model's blocks are counted, so this is called a two-layer transformer. Each step below is one notebook section; it prints the actual tensors, so you can follow a tweet such as "not good movie" from raw text to a sentiment prediction.

0. **The core idea**: a model is a pile of numbers (parameters) arranged in layers, and training adjusts them. Example: "not good movie" goes in and three scores come out, one each for negative, neutral and positive. With the starting random numbers the three are about equal (a blind guess); training changes the ~1.5M numbers bit by bit until the right score, here negative, is the highest.
1. **The data**: 15,000 labelled tweets, split 80/10/10 into train, validation and test with the same class balance in each. Every tweet carries a label given by a person (negative, neutral or positive); that label is the ground truth the model learns from and is scored against. About 45% of the tweets are neutral, so answering "neutral" without reading the tweet is already right about 45% of the time. That is the floor: a model that scores no higher has learned nothing from the words.
2. **Tokenization**: a tweet is lowercased and cut into words, `@handles` and `#hashtags`, and each one is replaced by its integer id. "not good movie" becomes 3 ids, padded with `<pad>` to 32; words never seen in training become `<unk>`.
3. **Embeddings**: the model keeps a table with one row per word in the vocabulary: 22,182 rows of 64 numbers each (1,419,648 numbers, 93% of the whole model). Looking a word up means taking its row, so a tweet of 32 ids becomes a `32 x 64` grid. The rows start random and are learned: training moves words used alike, such as "good" and "great", toward similar rows.
4. **Positional encoding**: a second table adds a vector for "1st word", "2nd word" and so on. Without it "not good" and "good not" would look identical to the model.
5. **Self-attention**: every word looks at every other word in the tweet and pulls in what is relevant. In the hand-checkable example "good" gives 67% of its attention to "not" and its vector turns negative.
6. **From one head to a whole model**: 2 attention heads plus a small MLP make a block, and 2 blocks are stacked. The word vectors of a tweet are then averaged into one vector and a final layer turns it into 3 scores (logits), one per sentiment. Two tweets are traced shape by shape, and every parameter is counted by hand.
7. **Before training**: all parameters are random, so the model guesses a tweet's sentiment right about 1 time in 3.
8. **Training**: guess the sentiment of 64 tweets, measure how wrong the guesses are (loss), work out which way to move each parameter (`.backward()`), and move it a little. This repeats for 8 passes over the training tweets. After each pass the model is scored on the 1,500 validation tweets, which are never used for the nudging: when that score stops improving while the training loss keeps falling, the model has started memorising the training tweets (here after pass 4). Early stopping keeps a copy of the model from the best pass and restores it at the end.
9. **The test set**: the 1,500 tweets held back until now give the final score: accuracy against the always-neutral baseline, precision/recall/F1 per sentiment, and a confusion matrix of which sentiments get mixed up.
10. **Recap**: each piece of jargon (parameter, layer, embedding, attention, logits, training) is mapped to the thing it was in the tweet model, and to what changes in a real LLM.

```bash
# Open in Colab:
# https://colab.research.google.com/github/kolodkin/samples/blob/main/llm-model-layers-tutorial/notebook.ipynb

# Or run locally:
jupyter lab llm-model-layers-tutorial/notebook.ipynb
```
