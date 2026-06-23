const { Model, DataTypes } = require('sequelize');
const sequelize = require('../config/database');
const Product = require('./Product');
const Warehouse = require('./Warehouse');

class Stock extends Model {}

Stock.init({
  id: {
    type: DataTypes.INTEGER,
    primaryKey: true,
    autoIncrement: true
  },
  product_id: {
    type: DataTypes.INTEGER,
    references: {
      model: Product,
      key: 'id'
    }
  },
  quantity: {
    type: DataTypes.INTEGER
  },
  warehouse_id: {
    type: DataTypes.INTEGER,
    references: {
      model: Warehouse,
      key: 'id'
    }
  }
}, {
  sequelize,
  modelName: 'Stock'
});

module.exports = Stock;