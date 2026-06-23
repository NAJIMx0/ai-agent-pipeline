const express = require('express');
const router = express.Router();
const Stock = require('../models/Stock');

router.get('/', async (req, res) => {
  try {
    const stocks = await Stock.findAll();
    res.json(stocks);
  } catch (error) {
    res.status(500).json({ message: 'Error fetching stocks' });
  }
});

router.post('/', async (req, res) => {
  try {
    const stock = await Stock.create(req.body);
    res.json(stock);
  } catch (error) {
    res.status(500).json({ message: 'Error creating stock' });
  }
});

router.put('/:id', async (req, res) => {
  try {
    const id = req.params.id;
    const stock = await Stock.findByPk(id);
    if (!stock) {
      return res.status(404).json({ message: 'Stock not found' });
    }
    await stock.update(req.body);
    res.json(stock);
  } catch (error) {
    res.status(500).json({ message: 'Error updating stock' });
  }
});

router.delete('/:id', async (req, res) => {
  try {
    const id = req.params.id;
    const stock = await Stock.findByPk(id);
    if (!stock) {
      return res.status(404).json({ message: 'Stock not found' });
    }
    await stock.destroy();
    res.json({ message: 'Stock deleted successfully' });
  } catch (error) {
    res.status(500).json({ message: 'Error deleting stock' });
  }
});

module.exports = router;